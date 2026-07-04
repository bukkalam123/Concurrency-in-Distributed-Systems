# 04 — The Memory Model and Happens-Before

> **Mental model:** Imagine each CPU core as a worker in a separate office, and shared memory as a central records room. Naively, you might think that when one worker updates a record, every other worker instantly sees the change — as if there were a single, shared whiteboard everyone reads. But the reality is far stranger: each worker keeps a *private notepad* (a store buffer and caches) where they jot changes before walking them over to the central room, and each worker reads from their own cached copies that may be stale. A change one worker made an hour ago might not yet have been carried to the central room, and another worker might still be reading their old copy. Worse, the workers do not even carry their changes over in the order they made them — an efficiency-minded office manager (the compiler and CPU) reorders the deliveries. So "did worker B see the update worker A made?" has no simple answer. The **memory model** is the office's official rulebook specifying exactly when a change one worker made is *guaranteed* to be visible to another; and the **happens-before relation** is the precise contract that rulebook establishes: if event A *happens-before* event B, then A's changes are guaranteed visible to B. Synchronization operations — locking a mutex, sending on a channel, an atomic store — are the *acts of publication and subscription* that create these happens-before guarantees. Without such an act connecting a write to a read, the reader may see the old value, a partial value, or — because of reordering — a value that seems to come from the future.

> **A second analogy:** Think of concurrent memory as a set of newspapers printed in different cities, reporting on the same events. You might assume all newspapers report events in the same order they occurred (a single global timeline everyone agrees on) — this intuitive ideal is called **sequential consistency**. But real newspapers, for efficiency, reorder and delay their reporting: the Chicago paper might print event X before event Y while the Boston paper prints Y before X, because each optimizes its own layout, and neither is "wrong" — there simply *is no single global order* that all observers agree on. This is a **relaxed memory model**, and it is what real hardware provides. The consequence is unsettling: two threads can observe the *same two writes in different orders*, so reasoning about "what happened first" globally is meaningless. The **happens-before relation** is how you *impose* the order you need: it is like a wire-service bulletin that says "this event is officially confirmed to precede that one," and only events connected by such bulletins have a guaranteed relative order across all observers. The synchronization primitives of chapter 02 are precisely the mechanisms that issue these bulletins — a mutex unlock/lock pair, a channel send/receive, an atomic store/load with the right ordering — and code not connected by any bulletin has no guaranteed ordering, which is exactly the definition of a data race (chapter 03). This chapter is the rulebook that makes all of that precise.

### Prerequisites
- Processes, threads, and goroutines (chapter 01) — the execution units whose memory interactions we govern
- Synchronization primitives (chapter 02) — the mechanisms that establish happens-before edges
- Race conditions and data races (chapter 03) — a data race is *precisely* the absence of a happens-before edge
- Basic understanding of CPU caches and that memory access is not instantaneous
- Comfort reading Go; some Java for the JMM discussion

### Builds toward
- Correct lock-free and atomic programming (acquire/release semantics, memory ordering)
- Understanding why synchronization primitives work (the formal basis of chapter 02's visibility guarantees)
- Distributed consistency models (sequential, causal, eventual) — the distributed analog of memory models
- The happens-before relation as it appears in logical clocks (Lamport) and causal ordering
- Correctly implementing patterns like double-checked locking, publication, and lazy initialization
- Reasoning about compiler and hardware optimizations in performance-critical concurrent code

This chapter is the theoretical capstone of the concurrency-foundations phase. Chapter 01 gave the execution units; chapter 02 the synchronization primitives; chapter 03 the hazards those primitives prevent and cause. This chapter answers the deepest question underlying all of them: *when, exactly, is a write by one execution unit guaranteed to be visible to a read by another?* The answer — the memory model and its happens-before relation — is what makes the previous chapters' guarantees precise. It explains *why* a mutex provides visibility (chapter 02), gives the formal definition of the data race the race detector hunts (chapter 03), and, crucially, introduces the happens-before relation that reappears — lifted across machines — as the causal ordering at the heart of distributed consistency. It is the most abstract chapter of the phase and the one whose ideas propagate furthest.

---

## 1. What is it?

### 1.1 Definition and scope

This is the theoretical capstone of the concurrency-foundations phase, and section 1 is correspondingly long and dense because the memory model is inherently abstract and its precision is the entire point — a vague grasp of happens-before leads directly to the subtle, hardware-dependent bugs that are the hardest in all of software. Read it slowly; the payoff is the ability to reason about *why* concurrent code is correct, not merely to follow rules by rote.

A **memory model** (more precisely, a *memory consistency model*) is a formal specification of the guarantees a system provides about *when and whether* a write to memory by one execution unit becomes visible to reads by other execution units, and in what order operations appear to occur. It is a contract between the programmer and the system (the language, compiler, and hardware): the programmer agrees to follow certain rules (chiefly, to synchronize access to shared data), and in exchange the system guarantees certain visibility and ordering properties. Every language that supports shared-memory concurrency — Go, Java, C++, Rust — defines a memory model, because without one, concurrent programs would have no well-defined meaning at all.

It helps to notice that the memory model is a *specification*, not an *implementation* — it says what guarantees hold, not how they are achieved, and this separation is what gives the model its power. The same memory-model guarantee (say, "an atomic store-release happens-before the load-acquire that reads it") is implemented completely differently on x86 (where the hardware already orders most operations and the compiler emits few barriers) than on ARM (where the compiler must emit explicit `dmb` fences to enforce the same ordering). Because the model is specified abstractly in terms of happens-before rather than in terms of any particular barrier or cache protocol, a single program written against the model runs correctly on every conforming implementation, and the compiler is free to choose the cheapest implementation for each target. This is exactly the same design discipline as an interface versus its implementations: you program against the contract and the implementers honor it however they can, which is why the abstract happens-before vocabulary — not the concrete barrier vocabulary — is the right level to think and reason at.

This section is longer and denser than the others because the memory model is inherently abstract and precise, and getting the concepts exactly right is the whole point. The central, counterintuitive fact that motivates the entire subject is this: **on modern hardware, a write by one core is not instantaneously and uniformly visible to other cores.** Naive intuition imagines memory as a single shared array that all cores read and write directly and instantly, so that the moment one core writes `x = 1`, every other core reading `x` sees `1`. This intuition — formalized as *sequential consistency* — is *false* for real hardware. In reality, each core has private caches and store buffers; a write may sit in a store buffer before reaching cache, and cache-coherence protocols propagate changes with delay; and, most disruptively, both the *compiler* and the *CPU* reorder operations for performance. The memory model exists to specify, amid all this, exactly what a program can rely on.

There are three distinct phenomena the memory model must address, and distinguishing them is essential. First, **visibility**: whether a write by one unit is seen *at all* by another (it might not be, if the write sits in a store buffer or the reader reads a cached stale value). Second, **ordering**: the *order* in which one unit's operations appear to another (which may differ from program order due to reordering). Third, **atomicity**: whether an operation appears indivisible or can be observed half-done (torn). A memory model specifies guarantees about all three, and the guarantees differ between *synchronized* accesses (which get strong guarantees) and *unsynchronized* accesses (which get essentially none — undefined behavior for data races). Keeping these three phenomena distinct clarifies which guarantee a given primitive provides.

A frequent source of confusion is conflating atomicity with the other two, so it is worth separating them with a concrete example. Consider a 64-bit counter incremented by many threads: making the counter *atomic* (indivisible) prevents *torn* reads and lost read-modify-write updates, but atomicity alone says nothing about whether some *other* variable written just before the increment is visible to a thread that observes the increment — that is the *ordering/visibility* dimension, which depends on the atomic's memory-order specification, not on its atomicity. Conversely, a variable can enjoy perfect *visibility* (every thread eventually sees the latest value, via a happens-before edge) while still suffering *lost updates* if the read-modify-write is not atomic. The lesson is that atomicity answers "can this single operation be observed half-done?", visibility answers "is the write seen at all?", and ordering answers "in what order relative to other operations?" — three orthogonal questions, and a correct design must satisfy whichever of them its logic actually requires, using a primitive that provides exactly those. Reaching for `volatile` (visibility/ordering but not atomicity) to fix a lost-update bug (which needs atomicity) is the classic mistake that follows from blurring these.

The single most important concept the memory model provides is the **happens-before relation**, a partial order over the operations of a concurrent program. Informally, if operation A *happens-before* operation B, then the effects of A (its writes) are guaranteed to be visible to B, and A appears to occur before B. The word "partial" is crucial: not every pair of operations is ordered by happens-before — only pairs connected by program order within a single unit, or by synchronization between units. Operations *not* ordered by happens-before are *concurrent*, and there is *no guarantee* about their relative order or visibility. A **data race** (chapter 03) is precisely defined in these terms: it is two conflicting accesses (to the same location, at least one a write) that are *not ordered by happens-before*. This is the rigorous version of chapter 03's informal "unsynchronized concurrent access," and it is why establishing happens-before edges (via synchronization) is exactly how you eliminate data races.

Finally, it is worth framing the whole subject as a bargain between performance and predictability. A perfectly intuitive memory model (sequential consistency, where everything happens in a single global order visible to all) is *expensive* — it forbids the reorderings and buffering that make modern CPUs and compilers fast. So real systems provide *relaxed* memory models that permit these optimizations, in exchange for the programmer accepting that visibility and ordering are only guaranteed where happens-before edges exist. The memory model is the precise statement of this bargain: "you may assume sequential consistency *if* your program is data-race-free (properly synchronized); otherwise, all bets are off." This principle — **sequential consistency for data-race-free programs (SC-DRF)** — is the design goal of most modern language memory models, and it is the practical rule that lets you reason simply (as if memory were sequentially consistent) *provided* you synchronize correctly.

There is a subtle asymmetry in this bargain that repays careful thought: the memory model gives you *maximal* freedom to optimize (the compiler and hardware may reorder arbitrarily) and *maximal* simplicity to reason (pretend SC), but these two gifts are handed to two different parties and are only mutually consistent because of the data-race-free precondition. The compiler and hardware get their freedom by *assuming* the program is race-free; the programmer gets SC reasoning by *guaranteeing* the program is race-free. The precondition is the hinge on which both gifts turn, and a data race breaks the hinge: the moment two conflicting accesses go unordered, the compiler's optimizing assumption is false, so the transformations it applied (which were sound under the assumption) can now produce results the programmer's SC reasoning never predicted. This is why a data race is not merely "a value might be stale" but genuinely undefined behavior — the optimizations were licensed by a premise the race violates, so their consequences are unbounded. Understanding SC-DRF as a two-party contract with a shared precondition, rather than as a single rule, explains why breaking it forfeits *all* guarantees at once rather than degrading gracefully.

### 1.2 Sequential consistency — the intuitive ideal

**Sequential consistency (SC)**, defined by Leslie Lamport in 1979, is the strongest and most intuitive memory model: the result of any execution is *as if* all operations of all execution units were executed in *some single sequential order*, and the operations of each individual unit appear in that order in the sequence in the order specified by its program. In plain terms: there is a single global timeline into which all operations interleave, every unit's operations keep their program order, and every unit sees the same global order. This is the model everyone *intuitively assumes* — it matches the mental picture of memory as a shared array that operations touch one at a time.

Under sequential consistency, reasoning about concurrent programs is (relatively) tractable: you consider all possible interleavings of the units' operations (keeping each unit's program order), and the program is correct if every interleaving produces a valid result. The lost-update analysis of chapter 01 implicitly assumed SC — it reasoned about interleavings of load/add/store as if there were a single global order. SC is the model under which most people's intuition about concurrency is (approximately) correct, which is exactly why relaxations of it are so surprising and dangerous. Importantly, even under SC, concurrency hazards like data races and race conditions still exist — SC does not make unsynchronized code correct; it only guarantees a single global order of the (still-interleaved) operations.

This last point deserves emphasis because it is a common trap to think SC would make concurrency "safe." SC removes only *one* class of surprise — the out-of-order and stale-visibility surprises of relaxed models — but it leaves entirely intact the *interleaving* surprises that are the substance of chapters 01 and 03. Under SC, `counter++` by two threads can still lose an update, because SC permits the interleaving load-A, load-B, store-A, store-B where both threads read the same old value; SC merely guarantees that whatever interleaving occurs is *some* single global order, not that the order is the one your logic needs. So SC is best understood as making concurrency *reasoning* tractable (you enumerate interleavings rather than also enumerating reorderings), not as making concurrency *correct*. The correctness still comes from synchronization that constrains the interleavings, and SC is the backdrop against which that reasoning is done. Confusing "sequentially consistent" with "correct" is a category error: SC is a property of the *execution model*, correctness is a property of *your program within that model*.

The catch — and the reason SC is not what real hardware provides — is *cost*. Guaranteeing a single global order that all cores agree on requires the hardware to essentially serialize memory operations in a way that defeats the performance optimizations modern CPUs depend on: store buffers (which let a core continue before its write reaches memory), out-of-order execution, and speculative execution all *violate* strict SC because they allow operations to take effect in an order different from program order. Enforcing SC would require flushing store buffers and adding memory barriers around every access, crippling performance. So real hardware provides *weaker* models, and real languages provide memory models that permit the compiler and hardware to reorder — recovering the *illusion* of SC only for properly synchronized (data-race-free) programs.

It is worth internalizing that SC is a property that can hold at different *levels*. Hardware can provide SC (few do, for performance); a language can provide SC for certain operations (Go's and Java's atomics are sequentially consistent, for instance); and a *program* can behave *as if* under SC even on relaxed hardware, *if* it is data-race-free and uses synchronization correctly (the SC-DRF guarantee). So when we say "reason as if sequentially consistent," we mean: for a correctly-synchronized program, the language memory model promises the program will *behave* as though it ran under SC, even though the underlying hardware reordered freely between synchronization points. This is the practical gift of the SC-DRF design: correct synchronization lets you keep your intuitive SC mental model despite the relaxed reality underneath.

The multi-level nature of SC also explains a phenomenon that surprises many learners: why the *same* concept (sequential consistency) appears both as an expensive property nobody's hardware provides and as a routine property Go's atomics do provide. The resolution is that SC over *all* memory operations is what is expensive — it would force every plain load and store to be globally ordered — whereas SC restricted to a *small distinguished set* of operations (the atomics, the volatiles, the lock operations) is cheap, because those operations are rare relative to plain memory accesses and only they need the barriers. Go and Java give you SC over the *synchronizing* operations while leaving plain accesses relaxed, and this is exactly enough: since your data accesses are ordered relative to each other *through* the synchronizing operations (by happens-before), and the synchronizing operations are themselves globally ordered (SC), the whole race-free program behaves as if fully SC. So "SC atomics" is not a contradiction with "SC hardware is too expensive" — it is the clever restriction of the expensive property to the few operations that carry the ordering, which is the entire engineering trick behind making relaxed hardware present an SC face to correctly-synchronized programs.

### 1.3 Why compilers and CPUs reorder

To understand relaxed memory models, you must understand *why* reordering happens — it is not malice but performance, and it comes from two independent sources: the *compiler* and the *CPU*. Both reorder operations that, *in a single-threaded view*, are equivalent, because single-threaded correctness is all either is obligated to preserve absent synchronization. The trouble is that reorderings invisible to a single thread become visible to *other* threads, which is where relaxed-memory surprises come from.

The precise rule that both the compiler and the CPU obey is worth stating in one sentence, because it demystifies the whole subject: *any reordering is permitted as long as it does not change the observable behavior of the program run in isolation (single-threaded).* This is often called the "as-if" rule — the optimized program must behave *as if* it executed exactly as written, from the perspective of a single thread with no concurrent observers. Every reordering, register allocation, dead-store elimination, and speculative load is licensed by this rule and only this rule. The catastrophe for concurrency is that "single-threaded observable behavior" excludes, by definition, the observations of *other* threads, so a transformation that is invisible in isolation can be glaringly visible to a concurrent thread reading the same memory. The memory model is, in a sense, the patch to the as-if rule for the concurrent world: it says the as-if rule still applies *except* that synchronizing operations are also observable events across threads, so reorderings may not cross them in the forbidden direction. Seeing reordering as "the as-if rule, blind to other threads" is the cleanest mental model for why unsynchronized concurrent code breaks and synchronized code does not.

The **compiler** reorders as part of optimization. It may hoist a load out of a loop (reading a variable once instead of each iteration, assuming it does not change — which is false if another thread writes it), reorder independent statements, keep a variable in a register (so a write by another thread is never seen), eliminate a "redundant" read, or coalesce writes. Every one of these is *correct for single-threaded code* (the compiler is permitted to assume no data races) but can break concurrent code. The classic example: a thread loops `while !done {}` waiting for another thread to set `done = true`; the compiler, seeing `done` unchanged within the loop, may hoist the read out and loop forever on a cached `false`. The compiler did nothing wrong by its rules — the code has a data race (unsynchronized `done`), and the memory model licenses the optimization for race-free code.

It is worth cataloguing the specific compiler transformations that break naive concurrent code, because recognizing them by name makes the bugs predictable rather than mysterious. *Loop-invariant code motion* hoists a read whose value the compiler believes is unchanged, which is the spin-flag bug. *Common subexpression elimination* collapses two reads of the same variable into one, so a value that changed between them is read only once. *Dead-store elimination* removes a write the compiler thinks is never read (but another thread reads it). *Register promotion* keeps a variable in a register across a region, so writes never reach memory and reads never see memory. *Store-to-load forwarding* and *store coalescing* merge or reorder writes. *Speculative and hoisted loads* read a value before the control flow that guards it. Every one of these is correct under the single-threaded as-if rule and every one can corrupt concurrent logic on a shared variable that lacks a happens-before edge. When a concurrency bug appears "impossible" from reading the source, it is almost always one of these transformations having rewritten the source into something with different concurrent behavior — which is precisely why you must reason about the memory model's guarantees rather than the literal text you wrote.

The **CPU** reorders at runtime, through several mechanisms. *Store buffers* let a core queue a write and continue executing before the write reaches cache, so the write becomes visible to other cores later than it appears in program order (this is the source of the famous *store-load reordering* on x86). *Out-of-order execution* lets the CPU execute independent instructions in whatever order keeps its pipelines full. *Speculative execution* runs instructions ahead of a branch's resolution. *Cache-coherence protocols* propagate writes between cores' caches with delay. Different CPU architectures provide different *hardware memory models*: x86 is relatively strong (Total Store Order — mostly no reordering except store-load), while ARM and POWER are much weaker (they allow extensive reordering), which is why concurrent bugs sometimes appear only on ARM. The memory model must account for the *weakest* hardware the language targets.

The distinction between the *two* CPU-level reordering effects — reordering of when instructions *execute* versus reordering of when their effects *become visible* to other cores — is subtle but important. Out-of-order and speculative execution reorder when instructions retire within a single core, but a core's cache-coherence protocol still presents a consistent view of memory *to that core*; the cross-core surprises come primarily from the *store buffer* and the *propagation delay* of writes to other cores' caches. On x86's Total Store Order, in fact, cores execute out-of-order internally yet the *visible* effect is almost SC — the one exception being store-load reordering, which arises specifically because a core can read its own later load from cache while an earlier store still sits in its store buffer, unseen by others. This is why x86 is described as "strong" despite doing heavy out-of-order execution: the out-of-order engine is constrained to present TSO-visible behavior. ARM and POWER, by contrast, allow the *visible* effects to reorder much more freely, because their store buffers and coherence protocols do not enforce the near-total ordering TSO does. Separating "executes out of order" from "becomes visible out of order" clarifies why a strongly out-of-order CPU (x86) can still be a strong *memory* model, and why the memory model cares about visibility order, not execution order.

The crucial consequence is that **program order is not execution order, and execution order as seen by other threads can differ from both.** A thread that writes `a = 1; b = 2` might have those writes become visible to another thread in the order `b`, then `a` (if reordered), so the other thread could see `b == 2` while `a` is still `0` — a "impossible-looking" state under SC intuition. This is not a hardware bug; it is the defined behavior of relaxed memory models, and it is *only* prevented where you insert synchronization (memory barriers, atomics with ordering, locks) that forbids the reordering across specific points. Understanding that both the compiler and the CPU reorder, for performance, and that their reorderings are invisible single-threaded but visible cross-thread, is the key to understanding why the memory model and happens-before are necessary.

A question that naturally arises is *why the hardware does not simply provide sequential consistency* and spare programmers all this trouble — and the answer, quantitatively, is that SC would forfeit most of the performance gains of the last several decades of CPU design. The store buffer alone typically hides tens to hundreds of cycles of write latency per store; out-of-order execution extracts instruction-level parallelism worth large multipliers on throughput; speculative execution keeps deep pipelines full across branches. Enforcing SC would require, in effect, that every memory operation complete and become globally visible before the next begins, serializing exactly the operations these optimizations overlap. Benchmarks of SC-enforcing hardware modes and of code that inserts a full barrier after every access show slowdowns often measured in multiples, not percentages. This is why no mainstream high-performance architecture provides SC: the cost is not a rounding error but a fundamental sacrifice of the mechanisms that make modern processors fast. The relaxed memory model is the deal the industry struck to keep those mechanisms while still permitting correct concurrent software — you pay the barrier cost only at your rare synchronization points, not on every access. Understanding the *magnitude* of what SC would cost is what makes the relaxed model's existence feel inevitable rather than perverse.

### 1.4 The happens-before relation — formally

The **happens-before relation** (written A → B, "A happens-before B") is the memory model's central formal tool: a *partial order* over the memory operations of a program that captures which operations' effects are guaranteed visible to which others. It is built from two kinds of edges. First, **program order** (sometimes called *sequenced-before*): within a single execution unit, operations are ordered as they appear in the program — if A comes before B in the same goroutine's code, then A → B. Second, **synchronization edges**: certain paired operations across units establish happens-before — for example, a mutex `Unlock` happens-before the subsequent `Lock` of the same mutex by another unit; a channel send happens-before the corresponding receive; an atomic store-release happens-before the atomic load-acquire that reads it. Happens-before is the *transitive closure* of these edges: if A → B and B → C, then A → C.

The formal properties of happens-before as a mathematical relation are worth naming precisely, because they license the reasoning you do with it. Happens-before is *irreflexive* (an operation does not happen-before itself), *antisymmetric* (if A → B then not B → A — you cannot have a cycle, which would be a causal paradox), and *transitive* (the chaining property above). A relation with these properties is a *strict partial order*, and the word "partial" is the operative one: unlike a *total* order (where every pair is comparable), a partial order leaves some pairs *incomparable* — neither A → B nor B → A holds — and those incomparable pairs are exactly the *concurrent* operations. This is not a defect of the relation but its whole point: concurrency *is* incomparability under happens-before. When you later meet vector clocks in the distributed setting, you will find they are precisely a mechanism for computing this partial order — vector-clock comparison returns "before," "after," or "incomparable/concurrent," which are the three possible relationships between two elements of a partial order. So the abstract algebra here (strict partial order, with incomparability meaning concurrency) is not idle formalism; it is the exact structure that both the race detector and distributed causal-ordering machinery compute.

The formal guarantee happens-before provides is precisely about visibility: **if A → B, then all memory writes made by (or before) A are guaranteed visible to B (and to operations after B).** Conversely — and this is the part that catches people — **if there is no happens-before relation between two operations, there is no guarantee about their relative order or visibility.** Two operations with no happens-before edge between them are *concurrent*, and one may or may not see the other's effects; the result is unspecified. This is why the happens-before relation is a *partial* order: many pairs of operations (those in different units not connected by synchronization) are simply *unordered*, and for those, no guarantees hold.

This lets us give the rigorous definition of a **data race** promised in §1.1: a data race occurs when there are two conflicting memory accesses (same location, at least one a write) that are *not ordered by happens-before* — i.e., they are concurrent. A **data-race-free (DRF)** program is one in which every pair of conflicting accesses *is* ordered by happens-before (via synchronization). The SC-DRF guarantee then states: *a data-race-free program behaves as if sequentially consistent.* This is the whole game: by establishing happens-before edges between all conflicting accesses (through synchronization), you make your program DRF, which earns you the right to reason as if under SC. A data race is exactly a missing happens-before edge, and the race detector (chapter 03) works by tracking the happens-before relation and flagging conflicting accesses not ordered by it.

The happens-before relation is elegant because it *unifies* everything from the previous chapters. A mutex works because `Unlock` → `Lock` establishes the happens-before edge that makes the previous holder's writes visible to the next. A channel works because send → receive establishes the edge that publishes the sender's writes to the receiver. `sync.Once` works because the `Do` that runs the function happens-before all `Do` calls that return, publishing the initialized state. Every synchronization primitive is, at bottom, a *mechanism for establishing happens-before edges*, and the visibility guarantees chapter 02 asserted are all consequences of those edges. Once you see synchronization as "establishing happens-before," the memory model stops being mysterious and becomes the precise accounting of which edges each primitive creates.

A useful discipline that follows from this unification is to ask, for any synchronization primitive you encounter — including ones not covered in this curriculum, like semaphores, condition variables, barriers, or futures — the single question "which happens-before edges does this establish, and between which operations?" Once you can answer that, you understand the primitive's *visibility* semantics completely, independent of its *scheduling* semantics. A condition variable, for instance, establishes an edge from the signaling thread's writes (before `Signal`) to the awakened waiter's reads (after it returns from `Wait`), which is why the state the signaler set is visible to the waiter. A `Future`/`Promise` establishes an edge from the producer's completion of the value to any consumer that reads the resolved future. A cyclic barrier establishes edges from every participant's pre-barrier writes to every participant's post-barrier reads. Reducing each primitive to its happens-before edges is a powerful cross-cutting skill: it lets you learn a new primitive by asking one question, and it lets you verify visibility in code using primitives you have never formally studied, because the edge — not the primitive's name — is what determines correctness.

### 1.4b Conflicting accesses and the precise data-race definition

Before moving to acquire/release, it is worth stating the notion of *conflicting accesses* precisely, since it is the other half of the data-race definition. Two memory accesses *conflict* if they access the *same memory location* and *at least one is a write*. Thus read-read pairs do not conflict (neither changes anything), while read-write and write-write pairs do conflict. Combining this with happens-before gives the exact definition: **a data race is a pair of conflicting accesses that are not ordered by happens-before** (i.e., that are concurrent). Both conditions are necessary: accesses that do not conflict (two reads) are never a data race regardless of ordering, and conflicting accesses that *are* ordered by happens-before (via synchronization) are not a data race. This precision matters practically: it tells you that you need synchronization only between *conflicting* accesses, so read-only shared data (only reads, no conflicts) needs no synchronization after publication, which is exactly why immutable data is so pleasant. It also tells you that adding synchronization between non-conflicting accesses (e.g., locking around reads of never-written data) is wasted effort. The conflict notion sharpens "when do I need an edge?" to "between conflicting accesses" — no more, no less.

A boundary case worth clarifying is what "same memory location" means when data is not a single scalar. For a struct, a slice, or an object, each *field* or *element* is a distinct location for the purposes of conflict: two goroutines writing *different* fields of the same struct do not conflict (no shared location), while two writing the *same* field do. This is exactly why the WaitGroup example in §5.9 is safe when workers write *distinct* indices of a slice — those are different locations, so no conflict — and would be racy if they wrote the same index. The subtlety is that some "single" operations touch multiple locations under the hood: appending to a slice may reallocate its backing array and update the slice header (pointer, length, capacity), so concurrent appends to the "same slice" conflict on the header even if you imagine them touching different elements. Reasoning at the granularity of *actual* memory locations, not at the granularity of the *variable name* you wrote, is what makes conflict analysis accurate; the compiler and hardware operate on locations, and so must your conflict reasoning.

Another practical consequence of the conflict definition is that it tells you *initialization* often needs no synchronization even for data later shared. If a value is fully written by one goroutine *before* any other goroutine could possibly access it — for example, constructed before the `go` statement that launches the goroutines that read it — then the construction writes and the later reads are ordered by the `go`-statement happens-before edge, and there is no concurrent conflict at all. This is why so much shared read-only configuration can be built at startup with plain (unsynchronized) writes and then read freely: the temporal separation, made into a happens-before edge by the launch, means the constructing writes never conflict with the reads. Recognizing this pattern — "built before launch, read after" — saves needless locking and clarifies that the danger is *concurrent* conflict specifically, not the mere fact that data is shared.

### 1.5 Acquire and release semantics

The paired operations that establish happens-before edges have a standard vocabulary: **acquire** and **release** semantics, which describe how an operation constrains the reordering of *other* memory operations around it. A **release** operation (like a mutex `Unlock` or an atomic store-release) guarantees that all memory operations *before* it in program order are completed and visible *before* the release takes effect — nothing before the release can be reordered to after it. A **acquire** operation (like a mutex `Lock` or an atomic load-acquire) guarantees that all memory operations *after* it in program order happen *after* the acquire takes effect — nothing after the acquire can be reordered to before it. Together, a release paired with a matching acquire (release by one unit, acquire by another reading what the release published) establishes a happens-before edge: everything before the release is visible to everything after the acquire.

The asymmetry is the point and worth dwelling on. A release is a "one-way barrier" that keeps prior operations from sliding *forward* past it; an acquire is a one-way barrier that keeps subsequent operations from sliding *backward* past it. This is exactly what a critical section needs: `Lock` (acquire) prevents the critical section's operations from leaking out *before* the lock is held, and `Unlock` (release) prevents them from leaking out *after* the lock is released, so the critical section's memory effects are correctly bracketed and, crucially, *published* to the next holder. The mnemonic: *acquire* keeps things *in* (subsequent ops stay after), *release* pushes things *out* (prior ops complete and become visible before release). This acquire/release framing is the precise mechanism behind chapter 02's assertion that "unlocking publishes and locking subscribes."

It is illuminating to see what would go wrong if the barriers were the *opposite* way around, because it justifies why the asymmetry is exactly as it is. Suppose `Lock` were a release and `Unlock` an acquire. Then a critical section's operations could be reordered *before* the `Lock` (since a release only stops prior ops from moving forward, not subsequent ops from moving backward), meaning your protected reads and writes could execute *before* you actually held the lock — a disaster, since another holder could be running simultaneously. Symmetrically, they could leak *after* the `Unlock`, executing while a subsequent holder ran. The critical section would not be contained at all. The correct assignment — `Lock` acquire, `Unlock` release — is precisely the one that traps the critical section between the two one-way barriers: acquire stops ops from escaping before the lock is held, release stops them from escaping after it is dropped. This "trapping" is the entire reason the pairing works, and running the counterfactual (barriers swapped) is the clearest way to feel why acquire-on-entry and release-on-exit is not an arbitrary convention but the only correct assignment.

A second point that the acquire/release framing clarifies is *why publication needs the release specifically*. When you publish data by storing a flag, the writes that construct the data come *before* the flag store in program order; a release on the flag store guarantees those constructing writes complete and become visible *before* the flag becomes visible. Without the release, the flag write could be reordered ahead of the constructing writes (a store-store reorder), and a reader that acquires the flag would see it set while the data is still absent — the double-checked-locking bug in its essence. So the release is not decoration on the publication; it is the exact guarantee that "everything I did to build this is visible before I announce it is ready." The matching acquire on the reader's side guarantees the symmetric thing: "everything I do after seeing the announcement sees the built data." The two halves together are the minimal machinery that makes publication safe, and neither half alone suffices.

Acquire/release is *weaker* (and cheaper) than full sequential consistency, which is why it is the preferred ordering for high-performance atomics. Under acquire/release, operations can still be reordered *within* the region between an acquire and a release, and there is no single global order of all release/acquire operations (only pairwise happens-before edges). This is sufficient for the common producer-consumer / publication pattern (produce data, release-store a flag; acquire-load the flag, consume data) and is cheaper than SC on weakly-ordered hardware because it requires fewer or weaker memory barriers. C++ and Rust expose acquire/release explicitly (`memory_order_acquire`, `memory_order_release`); Go and Java hide the choice, making their atomics sequentially consistent (stronger, slightly slower, but simpler and less error-prone). Understanding acquire/release explains *why* the paired-operation structure of synchronization establishes exactly the happens-before edge it does.

The reason acquire/release is strictly *weaker* than sequential consistency — and the practical difference it makes — is best seen in what each does *not* guarantee. Sequential consistency provides a single total order over *all* SC operations that every thread agrees on; acquire/release provides only *pairwise* happens-before edges between a release and the acquire that reads it, with no promise of a global order among independent release/acquire pairs. Concretely, under pure acquire/release, two threads observing two *different* pairs of release/acquire operations can disagree about their relative order — a phenomenon that cannot happen under SC. This matters for algorithms whose correctness depends on a globally-agreed order of independent operations (some lock-free algorithms and the classic "independent reads of independent writes" litmus tests), which need `seq_cst` rather than mere acquire/release. For the overwhelmingly common producer-consumer publication pattern, though, only the *pairwise* edge is needed, so acquire/release suffices and is cheaper. Knowing precisely what acquire/release lacks relative to SC — a global order among independent pairs — is what lets an expert decide when the cheaper ordering is safe and when the stronger one is mandatory.

### 1.6 Memory barriers (fences)

Beneath the acquire/release abstraction, the hardware mechanism that enforces ordering is the **memory barrier** (or *fence*): a special CPU instruction that forbids certain reorderings of memory operations across it. There are several kinds, corresponding to which reorderings they prevent: a *store-store* barrier ensures stores before it complete before stores after it; a *load-load* barrier orders loads; a *load-store* and *store-load* barrier order the respective pairs; and a *full barrier* prevents all reordering across it. When you use an acquire/release atomic or a mutex, the compiler emits the appropriate barriers under the hood — an acquire operation emits a barrier preventing subsequent operations from moving before it, a release emits one preventing prior operations from moving after it.

Mapping the abstract barrier kinds onto real instructions makes them concrete. On x86, the relevant fence instructions are `mfence` (a full barrier), `lfence`, and `sfence`, but because x86 is TSO the only reordering the hardware actually permits is store-load, so a full barrier (or a `lock`-prefixed instruction, which many atomics compile to) is needed only where you must prevent a later load from being reordered before an earlier store. On ARM, the workhorse is `dmb` (data memory barrier) with variants specifying which accesses it orders, along with the load-acquire (`ldar`) and store-release (`stlr`) instructions that implement acquire/release ordering directly in the load/store itself — an elegant design where the ordering is fused into the memory access rather than requiring a separate fence. This is why acquire/release maps so cleanly and cheaply onto ARM: the hardware has dedicated one-way-barrier instructions, so an acquire load is a single `ldar` rather than a plain load plus a fence. Knowing that "acquire/release" corresponds on ARM to `ldar`/`stlr` and on x86 largely to the incidental TSO ordering (with `lock`/`mfence` only for store-load) grounds the abstraction in the instructions your code actually compiles to.

Barriers are the low-level reality that the higher-level constructs (locks, atomics, channels) are built upon, and understanding them demystifies the whole stack. On a strongly-ordered architecture like x86, many barriers are implicit (the hardware already provides Total Store Order, so few explicit barriers are needed — mainly for store-load ordering), which is why some incorrect concurrent code accidentally "works" on x86 but breaks on ARM, where the hardware reorders more and explicit barriers are essential. This is a common and instructive bug: code tested only on x86 that relies on ordering the memory model does not guarantee, which then fails on ARM (a phone, a Graviton server) where the weaker hardware model exposes the missing barrier. The lesson is to rely on the *language memory model's* guarantees (which account for the weakest target hardware), not on the incidental behavior of the CPU you happened to test on.

Application programmers rarely write barriers directly — they use the higher-level primitives (mutexes, channels, atomics) that emit the correct barriers automatically. This is a deliberate and good design: barriers are extremely error-prone to place correctly by hand (you must reason about exactly which reorderings each barrier prevents on each architecture), so languages provide the higher-level abstractions that encapsulate the correct barrier placement. When you lock a mutex, you do not think about which barriers it emits; you rely on its happens-before guarantee. Barriers matter to you conceptually — they are *why* the primitives work — but you should almost never manipulate them directly, any more than you would write raw cache-coherence protocol messages. The exception is expert lock-free programming, where explicit memory ordering (and thus barriers) is unavoidable, and correspondingly dangerous.

There is one more reason to prefer the high-level primitives that is easy to overlook: barriers placed by hand are not just error-prone to *write* correctly but nearly impossible to *maintain* correctly. A barrier's correctness depends on the exact set of operations around it and on assumptions about which other threads do what — assumptions that live in the programmer's head, not in the code. When a later maintainer adds a memory access near a hand-placed barrier, or reorders two statements the barrier was silently relying on, the barrier can become insufficient with no visible sign, and the resulting bug manifests only on weak hardware under rare timing. A mutex or channel, by contrast, encapsulates the barrier *inside* an operation whose meaning is self-evident (`Lock`, `<-ch`), so its correctness travels with the operation and cannot be silently invalidated by nearby edits. This maintainability argument is, in practice, at least as important as the correctness-at-first-write argument: the primitives keep the ordering guarantee robust against the ordinary churn of code changes, which raw barriers do not. It is a special case of the general principle that encapsulating a subtle invariant inside a named abstraction protects it far better than documenting it in a comment next to open-coded logic.

### 1.7 The Go memory model

Go's memory model, formally specified at go.dev/ref/mem, is a good concrete example because it is relatively simple and central to this curriculum. Its foundational rule is the SC-DRF principle: *if you properly synchronize access to shared data, your program behaves as if sequentially consistent; if you have a data race, behavior is undefined* (the Go spec is explicit that a data race can produce arbitrary results, and Go programs with data races are considered incorrect). Go's memory model then enumerates the operations that establish happens-before edges, which are exactly the synchronization mechanisms of chapter 02, and it is worth knowing them because they are the tools you use to make Go programs correct.

The Go memory model's happens-before edges include: within a goroutine, program order (sequenced-before). Across goroutines: the `go` statement that starts a goroutine happens-before the goroutine's execution begins (so the parent's prior writes are visible to the child). A goroutine's completion does *not* by itself establish an edge — you need a `sync.WaitGroup` or channel to observe completion. A **channel** send happens-before the corresponding receive completes; and the close of a channel happens-before a receive that returns because the channel is closed; and for an *unbuffered* channel, a receive happens-before the corresponding send *completes* (the rendezvous). A **mutex**: for `sync.Mutex`/`sync.RWMutex`, the n-th `Unlock` happens-before the (n+1)-th `Lock` returns. **`sync.Once`**: the single call to `f` in `once.Do(f)` happens-before any `once.Do(f)` returns. And **atomics** (`sync/atomic`): Go's atomics are sequentially consistent, establishing happens-before edges between an atomic write and the atomic read that observes it. These edges are the complete toolkit for establishing visibility in Go.

Several of these edges have subtle details that trip up even experienced Go programmers, and they are worth spelling out. The `go` statement establishes an edge from the *launching* code to the goroutine's *start*, but crucially there is *no* edge in the reverse direction — a goroutine finishing establishes nothing on its own, which is why you need a WaitGroup or channel to safely read what a finished goroutine produced. The unbuffered-channel rule is the mirror image of the buffered case and is easy to get backwards: for an *unbuffered* channel the *receive* happens-before the *send completes*, because the sender blocks until the receiver is ready (the rendezvous), so the receiver's readiness is what the sender learns. For a *buffered* channel, only the ordinary send→receive edge holds, plus a more subtle edge tied to the buffer's capacity that most code never needs to reason about. And the channel-close rule — close happens-before a receive that returns the zero value because the channel is closed — is what makes the common "close a done channel to broadcast cancellation to many goroutines" pattern correct: every receiver observing the close is ordered after the closer's prior writes.

The Go memory model was significantly clarified in 2022 to state its guarantees more formally and to address questions the original informal version left ambiguous, and one clarification is especially worth knowing: the model now explicitly disclaims certain "out of thin air" outcomes and pins down the semantics of the `sync/atomic` operations as sequentially consistent. This matters because earlier the atomics' precise ordering was underspecified, and some programmers wrote code relying on orderings that were not actually guaranteed. The current model gives atomics a clear, strong (SC) semantics, which is why the atomic-flag and atomic-pointer patterns in this chapter are guaranteed correct rather than merely working in practice. When consulting the specification, use the current version rather than older blog-era descriptions, because the formalization changed some previously-fuzzy corners into precise guarantees — and precision is exactly what you need when the whole point is knowing what you may rely on.

A frequently-misunderstood point the Go memory model makes explicit: **you cannot rely on any ordering or visibility not established by one of these edges.** In particular, an unsynchronized read of a variable another goroutine writes has *no* guarantee — it may see the old value, the new value, or (for larger-than-word values) a torn value, and the compiler may even optimize the read away entirely. The famous illustration is a goroutine spinning on an unsynchronized boolean flag: without a happens-before edge, the spinning goroutine may *never* observe the write and loop forever. The fix is to establish an edge — use a channel, a mutex, or an atomic to publish the flag. The Go memory model is deliberately minimal and strict: it grants exactly the edges listed and nothing more, so correct Go concurrency means ensuring every cross-goroutine communication of data goes through one of these edge-establishing mechanisms.

Go's design philosophy shapes its memory model: because Go encourages message passing ("share memory by communicating"), the channel is the primary happens-before-establishing mechanism, and the model is designed so that idiomatic channel-based code is naturally correct. When you send data on a channel and another goroutine receives it, the send-happens-before-receive edge guarantees the sent data (and everything the sender did before) is visible to the receiver — no explicit synchronization of the data itself is needed, because the channel operation carries the happens-before edge. This is why "share memory by communicating" is not just a stylistic preference but a *memory-model* strategy: channels bundle data transfer with the visibility guarantee, so ownership-transfer designs are correct by construction.

It is worth being precise that "share memory by communicating" does not mean "never use a mutex" — Go provides mutexes for good reasons, and for some problems (a shared counter, a small critical section protecting a few fields) a mutex is simpler and faster than a channel. The slogan is a statement of *default*, not of prohibition: when data has a natural owner that changes over time, model that as passing the data through a channel rather than as multiple goroutines locking shared state, because the ownership-transfer framing is easier to reason about and correct by construction. When data is genuinely shared with no single owner — read and written by many goroutines throughout its life — a mutex is the honest tool, and forcing it into a channel shape is awkward. The memory-model insight underlying both is identical (each establishes happens-before edges); the slogan simply guides you toward the *transfer* framing where it fits, because that framing sidesteps the whole-set reasoning that shared-with-locks demands. Mature Go code uses both, choosing per the shape of the data, and understanding that both rest on the same happens-before foundation is what lets you choose well rather than dogmatically. The memory model is thus the formal foundation for Go's whole concurrency philosophy.

It is worth appreciating how the deliberate *minimalism* of the Go memory model is itself a design choice with consequences. By granting exactly the enumerated edges and nothing more, Go makes the set of things you must reason about small and enumerable — you can literally hold the whole list of edge-establishing operations in your head, which the §4.3 table does. Contrast this with C++, whose memory model is vastly larger (the full ordering spectrum, fences, consume ordering, and their interactions), reflecting its goal of maximum expressiveness. Go's smaller model is less powerful (you cannot express relaxed atomics for the last drop of performance) but far easier to use correctly, and this trade is entirely consistent with Go's overall philosophy of preferring a small, comprehensible feature set over maximal expressiveness. The memory model, in other words, is not an isolated technical artifact but an expression of the same values that shape the rest of the language: fewer knobs, safer defaults, and a strong bias toward code that is correct by construction when written idiomatically. Recognizing this helps you predict Go's behavior in unfamiliar corners — when in doubt, Go almost always chose the simpler, stronger, safer guarantee over the faster, weaker, more flexible one.

### 1.8 The Java memory model

The Java Memory Model (JMM), substantially revised in Java 5 (JSR-133, 2004), is historically important because its evolution taught the industry hard lessons about memory-model design, several of which directly inform Go's and C++'s models. Java, being an early mainstream language with threads and a portable bytecode (running on diverse hardware), had to specify memory semantics precisely, and its first attempt (pre-Java-5) was flawed — it did not correctly support common idioms and left `volatile` and `final` semantics ambiguous. The JSR-133 revision fixed this by adopting the happens-before framework and clarifying the semantics of `volatile`, `final`, and `synchronized`, establishing the SC-DRF guarantee for correctly-synchronized programs.

The JMM's key constructs map onto the concepts of this chapter. The `synchronized` keyword (Java's mutex) establishes happens-before: releasing a monitor (exiting a synchronized block) happens-before any subsequent acquisition of that monitor. The `volatile` keyword is Java's way to give a single variable acquire/release (indeed sequentially consistent) semantics: a write to a volatile variable happens-before every subsequent read of it, so volatile is the tool for the "publication flag" pattern — a volatile boolean spin-flag *works* where a plain boolean does not, because volatile establishes the happens-before edge (and prevents the compiler from hoisting the read). `final` fields have special semantics guaranteeing that a properly-constructed object's final fields are visible to other threads without synchronization (important for immutable objects and safe publication). And `java.util.concurrent`'s atomics and locks build on these.

The `final`-field guarantee is subtler and more important than it first appears, and it is the mechanism that makes Java's immutable objects (like `String` and the classes in `java.util.concurrent`) safe to share without synchronization. The JMM promises that if an object is *properly constructed* — meaning the reference to it does not "escape" (become visible to other threads) *during* construction — then any thread that obtains the reference after construction is guaranteed to see the correctly-initialized values of its `final` fields, *even without any synchronization on the publication*. This is a remarkable and deliberate exception to the general rule that publication needs a happens-before edge: `final` fields get a one-time visibility guarantee baked into the end of the constructor. The critical caveat is the "does not escape during construction" condition: if the constructor leaks `this` (registers the half-built object in a shared collection, starts a thread that captures it, passes it to a listener) before construction finishes, the guarantee is void, and other threads can see uninitialized final fields. This "leaking `this`" bug is a classic Java gotcha, and it is why the safe-construction rule is "never let `this` escape from a constructor." Understanding the `final` guarantee and its escape caveat is essential to reasoning about Java immutability correctly.

The JMM's treatment of `volatile` also carries a guarantee that is stronger than many programmers realize and worth stating precisely: a `volatile` write followed by a `volatile` read of the *same* variable establishes a happens-before edge, and — because of this — *all* writes the writing thread made before the volatile write (not just to volatile variables, but to plain variables too) become visible to the reading thread after the volatile read. This is the "piggyback" property: the volatile variable acts as a carrier that publishes *all* the preceding writes, exactly as a release/acquire pair does. It is why the publication pattern "write plain data, then volatile-write a flag; volatile-read the flag, then read the plain data" is correct — the flag's volatile semantics carry the plain data's visibility. Before JSR-133, this piggyback property was not guaranteed (volatile only ordered accesses to the volatile variable itself), which is why pre-2004 publication idioms were broken. The strengthening of `volatile` to publish preceding plain writes was one of the most consequential fixes of the memory-model revision, and it is the direct Java analog of what an atomic store-release does in Go.

The JMM is the origin of the famous **double-checked locking (DCL)** cautionary tale (§7c), which is worth knowing because it crystallizes why memory models matter. Before JSR-133, the DCL idiom for lazy singleton initialization was *broken* on the JMM: a thread could observe the singleton's reference as non-null (published) while the object's fields were not yet visible (because the write publishing the reference could be reordered before the writes constructing the object), so it would use a partially-constructed object. The JSR-133 fix made DCL correct *if* the singleton field is declared `volatile` (which adds the barriers preventing the harmful reordering). This saga demonstrated to the whole industry that naive lazy-initialization idioms are memory-model-sensitive and must use proper synchronization (or language-provided primitives like Go's `sync.Once` or Java's holder idiom). The JMM's lessons — the happens-before framework, the need for explicit ordering on publication, the SC-DRF guarantee — shaped every subsequent language memory model.

The historical arc here is instructive for anyone who thinks memory models are settled, dry specification. Java shipped to millions of developers with a *broken* memory model — one that could not correctly support the very idioms (double-checked locking, safe publication) that its documentation recommended — and it took years of effort by leading researchers and practitioners to diagnose the problem, design a fix, and standardize it as JSR-133. The fact that experts wrote, reviewed, and published broken concurrency idioms in respected books for years is the strongest possible evidence that memory-model reasoning is genuinely hard and genuinely necessary, not pedantry. Every subsequent language designer studied this saga: C++11's memory model, Go's, and Rust's all consciously adopted the happens-before / SC-DRF framework that JSR-133 pioneered, precisely to avoid repeating Java's mistake. So when you learn the happens-before framework in this chapter, you are learning the hard-won consensus that emerged from a real, expensive, industry-wide failure — which is a good reason to take its rules as non-negotiable rather than as academic niceties.

### 1.9 Atomics, volatile, and the tools for lock-free ordering

Across languages, there is a family of tools for establishing memory ordering on *individual variables* without full locks: Go's `sync/atomic`, Java's `volatile` and `java.util.concurrent.atomic`, C++'s `std::atomic`, and Rust's `std::sync::atomic`. These are the building blocks of lock-free programming (chapter 02, §1.8), and understanding their memory-model role is essential to using them correctly. An atomic operation provides two things: *atomicity* (the operation is indivisible — no torn reads/writes) and *ordering* (it establishes happens-before edges according to its memory-ordering specification). Both are needed: atomicity alone (without ordering) does not guarantee visibility of *other* variables; ordering is what publishes the surrounding writes.

The read-modify-write (RMW) atomics deserve separate attention, because they are the ones that enable lock-free algorithms beyond simple publication. Operations like *compare-and-swap* (CAS), *fetch-and-add*, and *swap* atomically read a value, compute a new one, and write it back as a single indivisible step — which is exactly the atomicity that plain `counter++` lacks. CAS is the most important: it atomically checks whether a location holds an expected value and, only if so, replaces it, reporting success or failure. This "check-then-set, atomically" is the primitive on which almost all lock-free data structures are built, because it lets a thread attempt an update and detect whether another thread interfered, retrying if so (the *CAS loop*). The memory-model role of these RMW atomics is that, like plain atomic loads/stores, they carry ordering — a CAS can have acquire, release, or acq_rel semantics — so a successful CAS both performs the update and establishes the happens-before edge. Understanding that RMW atomics provide *atomicity of a compound operation* (which loads and stores do not) is what distinguishes "atomic flag for publication" from "atomic counter/CAS for lock-free algorithms": the former needs only ordered load/store, the latter needs the indivisible read-modify-write.

A point that unifies the whole family is that the difference between a lock and an atomic is smaller than it looks: a lock is essentially a CAS loop plus a blocking wait. Acquiring a mutex is, at its core, a CAS that tries to set a "locked" flag from false to true; if it fails (someone else holds it), the mutex blocks the goroutine rather than spinning forever. So atomics are not an exotic alternative to locks but their *building blocks* — locks are implemented in terms of atomics, and the acquire/release semantics a lock provides come from the acquire/release semantics of the underlying atomic CAS. This is why the visibility guarantees of locks and atomics are described in the same happens-before vocabulary: they are the same mechanism at different levels of abstraction. Seeing a lock as "a CAS with a waiting policy on top" both demystifies how locks provide visibility (through their internal atomic) and clarifies when to use each: an atomic when you want the check-and-set without blocking, a lock when you want blocking mutual exclusion over a larger critical section.

The subtle and dangerous part is the *ordering* dimension, which languages expose differently. Go and Java (`volatile`) make atomics *sequentially consistent* by default — the strongest, most intuitive ordering, at some performance cost — which is a deliberate choice to reduce footguns. C++ and Rust expose the full spectrum of memory orderings (`relaxed`, `acquire`, `release`, `acq_rel`, `seq_cst`), giving expert programmers the power to use weaker (faster) orderings where correctness permits — and the power to get it catastrophically wrong. Using `relaxed` ordering when you needed `acquire`/`release` produces bugs that manifest only on weakly-ordered hardware (ARM) under specific timing — among the hardest bugs in all of software. The practical guidance for most programmers: use the strongest (default/sequentially-consistent) ordering, which Go and Java give you automatically; reach for weaker orderings only with expert knowledge and a measured need, and test on weakly-ordered hardware.

It helps to see the ordering spectrum as a ladder from cheapest-and-most-dangerous to safest-and-most-expensive, so you know what each rung buys. *Relaxed* provides only atomicity — no ordering at all — and is appropriate solely for cases where ordering genuinely does not matter, the textbook example being a statistics counter whose exact interleaving with other data is irrelevant (you only need the final count to be correct, not ordered relative to anything). *Acquire* (on loads) and *release* (on stores) provide the one-way barriers that establish pairwise happens-before, the right choice for producer-consumer publication. *Acq_rel* combines both for read-modify-write operations that both consume and publish. *Seq_cst* adds the global total order over all seq_cst operations, needed only when independent operations must be seen in a consistent order by all threads. The cost rises with each rung because each adds barriers; the danger *falls* with each rung because stronger ordering forgives more of the programmer's ordering assumptions. This inverse relationship — cost up, danger down, as you climb — is why the sane default is to start at the top (seq_cst) and descend only under proven need, rather than starting at the bottom and hoping you added enough ordering.

One more caution about the weak end of the spectrum: bugs from insufficient ordering are not merely rare but *systematically* hidden from the environments most programmers test in. They tend not to manifest on x86 (whose TSO accidentally provides much of the ordering that `relaxed` omits), not to manifest in debug builds (where the compiler reorders less), and not to manifest under light load (where the timing window is rarely hit). The combination means a `relaxed`-where-you-needed-`acquire` bug can pass every test on every developer machine and CI runner, ship, and then corrupt data in production on ARM under heavy load — the worst possible discovery path. This is the concrete reason the guidance is so conservative: the feedback loop for weak-ordering mistakes is broken, because the environments that would reveal the mistake are exactly the ones most teams do not routinely test in. Strong ordering by default is, in effect, insurance against a bug class whose defining feature is that you cannot easily test for its absence.

The canonical use of atomics for ordering is the **publication pattern**: one unit constructs some data and then does an atomic (release) store of a "ready" flag or a pointer; another unit does an atomic (acquire) load of the flag/pointer and, if set, reads the data. The atomic store-release/load-acquire pair establishes the happens-before edge that guarantees the constructed data is visible to the reader. This is exactly how lock-free publication, `sync.Once`, and correct double-checked locking work under the hood. The key insight is that the atomic on the *flag* carries the visibility guarantee for the *data* — you publish the data by releasing the flag, and subscribe to it by acquiring the flag. Getting this pattern right (atomic on the flag, with proper ordering) is the essence of correct lock-free publication, and getting it wrong (plain flag, or wrong ordering) is the essence of the double-checked-locking bug.

A recurring source of confusion is *what exactly* the atomic protects, so it is worth stating starkly: the atomic on the flag or pointer does *not* make the pointed-to data atomic or synchronized — it makes the *transfer* of that data safe by ordering it. After a reader acquires the flag and reads the data, the data is *plain* memory being read with *plain* loads; there is no ongoing synchronization on it. The atomic's job was to establish, at one instant, the happens-before edge that guarantees the data was fully written before the flag was set and is thus fully visible after the flag is seen. This is why the pattern *requires immutability of the data after publication*: once published, the data must not be written again, because further writes would be plain (unsynchronized) writes racing with the readers' plain reads. The atomic bought you a single safe handoff, not perpetual protection. Programmers who expect the atomic pointer to keep protecting the data they later mutate are conflating "the pointer is atomic" with "everything reachable from the pointer is synchronized" — a false and dangerous equivalence. The atomic guards the *edge*, immutability guards the *data*, and you need both.

### 1.10 Why this is the foundation of distributed consistency

The deepest reason this chapter matters for a distributed-systems curriculum is that the memory model and happens-before are the *local prototype* of distributed consistency models, and the connection is direct and profound. A memory model answers "when is a write by one core visible to a read by another core?" A distributed *consistency model* answers the identical question one level up: "when is a write by one node visible to a read by another node?" The vocabulary transfers almost verbatim. *Sequential consistency* is a memory model *and* a distributed consistency model (Lamport defined it for both). *Causal consistency* in distributed systems is the distributed version of the happens-before ordering — writes are visible in an order consistent with causality. *Eventual consistency* is a very relaxed model with even weaker guarantees than relaxed memory.

The happens-before relation itself, introduced here for shared memory, is *the same relation* Lamport defined for distributed systems in his seminal 1978 paper "Time, Clocks, and the Ordering of Events in a Distributed System" — and indeed he defined it for distribution *first*. In a distributed system, there is no shared memory and no global clock, so you cannot use physical time to order events across nodes; instead, you use the happens-before relation, captured by *logical clocks* (Lamport clocks) and *vector clocks*, to establish causal ordering. An event A happens-before B if A is before B on the same node, or A is a message send and B is its receive, or by transitivity — *exactly* the structure of the memory-model happens-before (program order + synchronization edges), with "message send/receive" playing the role of the channel send/receive edge. This is not an analogy; it is the same formal relation applied to a different substrate.

The correspondence goes deeper than the relation itself and extends to the *anomalies* each setting exhibits, which is perhaps the most striking part. The out-of-order visibility that a relaxed memory model permits — thread B sees write X before write Y though A did Y first — is structurally the same anomaly as a distributed system delivering messages out of causal order, where node B learns of effect X before its cause Y. The stale read of an unsynchronized flag is the same anomaly as a distributed read hitting a replica that has not yet received the latest update (read staleness in eventual consistency). The torn read of a multi-word value is the same anomaly as a distributed read observing a partially-applied multi-key transaction. In each case the shared-memory bug and the distributed anomaly are the same phenomenon — a violation of the happens-before ordering that the reader expected — differing only in whether the ordering was violated by a store buffer or by a network. This is why the *taxonomy* of consistency anomalies is shared across the two fields: the vocabulary of "stale read," "out-of-order visibility," and "lost update" applies verbatim to both, because both are governed by whether happens-before was preserved.

There is also a sobering lesson the distributed setting sends *back* to the shared-memory one. In distributed systems, you quickly learn that you cannot rely on wall-clock time to order events across nodes, because clocks drift and there is no global "now" — you must use logical clocks that track causality instead. The shared-memory analog, which programmers routinely violate, is that you cannot rely on *program text order* or *wall-clock timing* (like `time.Sleep`) to order events across threads, because the compiler and CPU reorder and there is no global instant at which all cores agree on memory. In both settings, the naive appeal to "time" — physical time across nodes, textual/temporal order across threads — is the seductive mistake, and in both the correct tool is the happens-before relation established by explicit communication or synchronization. Recognizing that "don't trust the clock, track causality" is the *same* lesson in both fields reinforces why the AGENTS conventions of this very project forbid using wall-clock time for cross-node ordering: it is the distributed restatement of "don't rely on `time.Sleep` for ordering," which this chapter warns against for threads.

This connection means that mastering the memory model and happens-before *here*, in the tractable shared-memory setting, is direct preparation for the harder distributed setting. When you later study logical clocks, causal consistency, and consensus, you will recognize happens-before as the familiar backbone. The shared-memory setting has the luxury that synchronization primitives can *establish* happens-before edges cheaply and reliably (a lock, a channel); the distributed setting must *reconstruct* the happens-before relation from message exchanges over an unreliable network (logical clocks), and must cope with the absence of a global clock and the possibility of node failures. But the underlying question — "what is the guaranteed ordering and visibility of events across independent units?" — and its answer — "the happens-before partial order, established by communication" — are identical. This chapter, then, is where you first meet the central conceptual tool of distributed systems, in its simplest form.

A concrete way to feel the continuity is to notice that the reasoning template of §5.10 — "for each pair of conflicting accesses, is there a happens-before edge?" — transfers almost unchanged to distributed reasoning, with only the edge sources changing. In shared memory the edges come from channels, mutexes, and atomics; in distributed systems they come from messages between nodes, and the "edge exists?" check becomes "do the vector clocks show a causal dependency?" But the *question* is identical, and so is the meaning of a "no" answer: unordered conflicting operations, which in shared memory is a data race and in distributed systems is a concurrent-update conflict that some conflict-resolution strategy (last-writer-wins, CRDT merge, application logic) must handle. So when you later study how distributed databases detect and resolve concurrent writes, you will recognize it as the same happens-before analysis you learned here, applied to a network and answered with logical clocks instead of with synchronization primitives. The template is the portable skill; the substrate is the only thing that changes across the threshold from shared memory to distribution.

### 1.11 The illusion the memory model sells you

It is worth stating explicitly what the memory model *gives* the programmer, because it is a subtle and generous bargain. The memory model lets you *pretend* memory is simple — a shared array with sensible, ordered visibility (sequential consistency) — *provided* you hold up your end of the bargain by writing data-race-free code. This is the SC-DRF guarantee restated as a gift: you do not have to reason about store buffers, cache coherence, and reordering *if* you synchronize correctly; the model promises your correctly-synchronized program will behave as though those complications did not exist. This is why most working programmers can write correct concurrent code without being memory-model experts: they follow the discipline (synchronize shared access, use channels and locks), and the model rewards them with the simple SC mental model. The complexity of the underlying hardware is *encapsulated* by the memory model and the synchronization primitives, surfacing only when you break the discipline (a data race) or deliberately pursue performance with weak ordering (expert territory). Understanding this bargain — "synchronize correctly, and you may reason simply" — is the practical essence of the memory model for everyday programming.

The flip side of the bargain is equally important: *if you break your end (a data race), the model owes you nothing.* A data race is undefined behavior, and the model explicitly permits arbitrary results, because the compiler and hardware were licensed to optimize under the no-races assumption. So the memory model is not a lenient contract that degrades gracefully; it is a strict one that gives you a great deal (SC behavior) for compliance and nothing at all for violation. This asymmetry is why "it seems to work despite the race" is a trap — the model does not promise the racy code will keep working, and it can break under a new compiler, a new CPU, or a new load. The bargain's strictness is what makes the discipline non-negotiable: there is no partial credit for a partially-synchronized program.

This strictness is often met with disbelief — "surely a data race just means I get one value or the other, not literally anything" — so it is worth explaining concretely how "undefined behavior" produces outcomes far worse than a wrong value. Because the compiler optimized under the assumption of no races, a race can cause it to have, for example, replaced two reads of a variable with one (so your code sees an impossible combination where the variable seems to be two values at once), or eliminated a bounds check it proved redundant under the no-race premise (so a racy write now corrupts unrelated memory), or hoisted a load such that a loop never terminates. These are not hypothetical: real compilers perform exactly these optimizations, and real programs have crashed, corrupted data, and hung because a data race made the optimizer's premise false. So "undefined behavior" is not lawyerly exaggeration; it is the honest description of what happens when the code the compiler actually generated (under a false premise) meets a concurrent execution the premise excluded. The value you "expected" from the race was never on the menu, because the compiler never generated code that would produce it.

The generosity of the bargain has a further practical implication that is easy to miss: it means the *cost* of correctness is remarkably low. Because a data-race-free program gets full SC behavior, you do not pay any performance penalty for the simplicity of your reasoning *beyond* the barriers your synchronization operations emit — and those you pay only at the synchronization points, which are rare relative to plain accesses. So "synchronize correctly and reason simply" is not a trade of performance for simplicity; it is very nearly free, because the relaxed hardware runs your plain accesses at full speed and you pay the ordering cost only at the handful of points where you actually establish edges. This is why the advice to "just synchronize properly and stop worrying about memory ordering" is not a counsel of mediocrity but genuinely the right engineering choice for the vast majority of code: the bargain gives you correctness and near-optimal performance simultaneously, with the only cost being the discipline of establishing an edge for every cross-thread communication.

### 1.12 Safe publication — the recurring pattern

A pattern that recurs throughout memory-model-correct programming, worth naming explicitly, is **safe publication**: the act of making a constructed object visible to other execution units in a way that guarantees they see it *fully constructed*. The problem safe publication solves is exactly the double-checked-locking bug: if you construct an object and then make it visible without proper ordering, another unit can see the reference before the object's fields are visible, using a half-built object. Safe publication requires that the writes constructing the object *happen-before* the read that observes the reference — which means the publication must go through a happens-before-establishing operation. There are several safe-publication mechanisms: publishing through a channel (send→receive edge), storing into a variable protected by a lock (unlock→lock edge), storing into an atomic/volatile field (store→load edge), or initializing in a `static`/`Once` initializer. Each establishes the edge that guarantees the object is seen fully constructed.

Safe publication is worth internalizing as a named pattern because "how do I safely share this newly-created object with other goroutines?" is a question you will face constantly, and the answer is always "publish it through a happens-before-establishing operation." Immutable objects make this especially clean: an immutable object, once safely published, can be shared by any number of readers with no further synchronization, because there are no writes to race on after publication — you need exactly *one* happens-before edge at publication time, then read-only sharing forever. This is why immutability plus safe publication is such a powerful and popular pattern (it underlies functional-style concurrency, persistent data structures, and copy-on-write designs): it reduces the memory-model reasoning to a single publication edge, after which the data is safe to share freely.

The scalability advantage of this pattern is worth quantifying qualitatively: because immutable data needs no synchronization *after* publication, the number of concurrent readers it can support is unbounded and their reads do not contend with each other at all. Contrast this with a mutex-protected mutable structure, where every read must acquire the lock, so readers serialize on lock acquisition and throughput is capped by lock contention. This is precisely why read-mostly data — configuration, routing tables, feature flags, cached lookups — is so often handled with immutable-snapshot-plus-atomic-pointer rather than a mutex: the readers, which vastly outnumber the writers, pay *nothing* for synchronization (a single atomic load with no contention), and only the rare writer pays the cost of building and publishing a new snapshot. The memory model is what makes this safe: the atomic pointer's edge guarantees each reader sees a fully-built snapshot, and immutability guarantees no reader's snapshot changes under it. Recognizing that immutability converts a contended, serialized read path into a contention-free, parallel one is a major performance lever, not merely a correctness convenience — it is why the pattern recurs in high-throughput systems from routers to databases. Recognizing when you are "publishing an object" — and ensuring it goes through a proper edge — prevents the whole family of partial-construction bugs.

It sharpens the concept to enumerate the distinct *forms* safe publication can take, because they trade off differently. The strongest and cleanest is *initialization before sharing*: fully construct the object before any concurrent access is possible (before the `go` that launches readers, or in a package `init`), so the construction is ordered before all reads by an unavoidable happens-before edge and no runtime synchronization is needed at all. Next is *publication through a synchronizing operation*: store the reference into a mutex-protected field, send it on a channel, or store it into an atomic/volatile, so the single publishing operation carries the edge. Weakest to reason about, but sometimes necessary, is *publication through a lazily-initialized holder* like `sync.Once`, which handles the tricky case where you cannot construct eagerly and multiple goroutines might race to be the initializer. These forms exist on a spectrum from "no runtime cost, but requires eager construction" to "handles lazy racy initialization, at the cost of the Once machinery," and choosing among them is a matter of *when* you can afford to construct, not *whether* you need an edge — you always need the edge; the forms differ only in how and when they supply it.

A safe-publication failure mode worth flagging specifically is publishing a *mutable* object and then handing out its reference to multiple readers who each assume they have a stable snapshot. The publication edge guarantees they see the object *as it was at publication*, but if the publisher (or anyone) later mutates it, those readers now race on the mutation, and the earlier clean publication does nothing to protect the *subsequent* writes. This is why safe publication and immutability are so often paired: safe publication gets the object to the readers correctly *once*, and immutability guarantees there is never a *later* write to race on. If the object must change, the correct move is not to mutate the published object but to construct a new one and publish it (copy-on-write), leaving existing readers with their valid old snapshot. Publishing-then-mutating is a subtle trap precisely because the publication looks correct in isolation — the bug is in the *ongoing* writes after publication, not in the publication itself, which is why "I published it safely" is a necessary but not sufficient condition for correctness when the data is mutable.

### 1.13 Why the memory model is a language-level, not just hardware-level, concept

A point that confuses many learners is *whose* memory model matters: the hardware's or the language's? The answer is that the *language* memory model is the one you program against, and it is deliberately defined to be *weaker* (more permissive) than any hardware it targets, so that a single program can run correctly on all of them. The language memory model says, in effect, "these are the guarantees you may rely on, regardless of the underlying hardware," and the compiler's job is to translate those guarantees into whatever barriers and instructions each target hardware requires. On x86 (strong hardware), the compiler may need few barriers to implement the language's guarantees; on ARM (weak hardware), it needs more. But *you* program against the language model, and the compiler handles the hardware differences. This is why relying on x86's incidental strong ordering is a bug: you are relying on the *hardware* providing more than the *language* guarantees, which breaks when the compiler targets weaker hardware that does not add barriers you never asked for.

This layering explains a subtle point about why the *compiler* is as much a source of reordering as the hardware. Even on strongly-ordered x86, the *compiler* can reorder, hoist, and cache accesses in ways that break unsynchronized concurrent code — the famous spin-on-plain-flag loop can fail on x86 not because of the hardware but because the compiler hoisted the read. So the language memory model must constrain *both* the compiler and the hardware, and its synchronization operations (atomics, locks) instruct *both* to preserve ordering: the compiler refrains from reordering across them, and it emits the hardware barriers that make the hardware refrain too. Understanding that a memory-model guarantee is enforced at two levels — compiler and hardware — is why the fixes (atomics, locks) work on both levels, and why "it's just the compiler" or "it's just the CPU" are both incomplete diagnoses. The language memory model is the unified contract that spans both.

A concrete way to internalize the two-level enforcement is to trace what a single mutex `Unlock` actually does at each level. At the *compiler* level, `Unlock` is a compiler barrier: the compiler must not move any memory access from before the `Unlock` to after it, and it must ensure values held in registers are written back to memory rather than kept privately — so the compiler flushes its own "reordering" and "caching in registers" optimizations across that point. At the *hardware* level, `Unlock` emits (on architectures that need it) a memory fence that forces the core's store buffer to drain and prevents the CPU from reordering the protected writes past the unlock, so the writes become visible to other cores in the required order. Two entirely separate machineries — the compiler's optimizer and the CPU's memory subsystem — are both constrained by that one `Unlock`. This is why replacing the mutex with a plain boolean "is-unlocked" flag fails on *both* levels (the compiler still reorders and caches, the CPU still buffers), and why the fix must be a real synchronizing operation that speaks to both. Seeing that a single high-level operation compiles into constraints at two independent levels is the clearest refutation of the two incomplete diagnoses "it's just the compiler" and "it's just the CPU."

---

## 2. Why does it matter?

The memory model is the most abstract topic in this phase, and its practical importance is easy to underestimate — until a subtle bug rooted in reordering or visibility costs you weeks. The subsections below explain why this abstract material is deeply practical. The recurring thread is that the memory model is simultaneously *the definition of concurrent correctness*, *the explanation for why the primitives work*, and *the foundation of distributed consistency* — so despite its abstraction it is among the most load-bearing topics in the entire curriculum, propagating into everything from a single mutex's visibility guarantee to a globally-distributed database's consistency model.

### 2.1 It defines what "correct" concurrent code even means

Without a memory model, a concurrent program has *no well-defined meaning* — you cannot say what it is guaranteed to compute, because the answer depends on unspecified compiler and hardware behavior. The memory model is the contract that gives concurrent programs meaning: it specifies exactly what visibility and ordering you can rely on. Every claim of the form "this concurrent code is correct" is *relative to a memory model* — correct means "produces valid results under all executions the memory model permits." So understanding the memory model is not optional theory; it is the definition of the correctness you are trying to achieve. Reasoning about concurrent correctness without knowing the memory model is like proving a theorem without knowing the axioms.

This point has a sharp practical edge when you review or inherit concurrent code. Without a memory model in mind, the only question you can ask is "does this look right?" — which, for concurrency, is nearly worthless, because the bugs are precisely the ones that look right. With the memory model, you can ask the *answerable* question: "for every shared variable, is every pair of conflicting accesses connected by a happens-before edge?" The first question has no defined answer; the second does, and answering it is a finite, mechanical check. This is the difference between reviewing concurrent code by gut feeling and reviewing it by verification, and it is why memory-model literacy transforms code review from theater into engineering. A reviewer who knows the model catches the missing edge that the author's intuition missed; a reviewer who does not can only nod at code that compiles and passes tests — the exact code most likely to harbor a latent race.

### 2.2 It explains why synchronization primitives work

Chapter 02 asserted that a mutex provides not just mutual exclusion but *memory visibility* — that unlocking "publishes" writes and locking "subscribes" to them. This chapter is *why* that is true: the mutex establishes a happens-before edge (unlock → lock) that guarantees visibility. Every synchronization primitive's visibility guarantee is a consequence of the happens-before edges it establishes. Without the memory model, "the mutex makes my writes visible" is a magic incantation; with it, it is a precise, understood mechanism. This understanding lets you reason about *novel* situations — whether a given piece of code has the visibility it needs — rather than only trusting memorized rules, and it is what lets you correctly build your own synchronization abstractions.

The building-your-own-abstractions point is not hypothetical in a distributed-systems curriculum: you will implement locks, leases, barriers, and coordination primitives, and each of those must correctly establish happens-before edges for the code that uses it. If you build a distributed lock but do not understand that its acquire must have acquire semantics and its release must have release semantics, you will produce a lock that provides *exclusion* but not *visibility* — clients will take turns but may see stale state, a bug that is far harder to diagnose than a plain deadlock. Every coordination primitive you build inherits the obligation to carry the happens-before edge its users depend on, and you can only discharge that obligation if you understand the memory model well enough to know which edge is required and how to establish it. So this chapter is not merely about *using* the standard primitives correctly; it is the prerequisite for *authoring* correct primitives, which is much of what the rest of the curriculum asks you to do.

### 2.3 It is the formal definition of a data race

Chapter 03 defined a data race informally as "unsynchronized concurrent access with at least one write." This chapter gives the *rigorous* definition: two conflicting accesses not ordered by happens-before.

This is worth stating as the through-line of the whole phase: chapter 03 introduced the data race operationally (unsynchronized concurrent access, at least one write) and showed how to detect it; this chapter gives it its true definition (conflicting accesses not ordered by happens-before) and shows *why* that is the right definition — because happens-before is exactly the relation that governs visibility, so its absence is exactly the condition under which visibility fails. The two chapters are not describing two things but one thing at two depths: the operational description tells you what to look for, and the formal definition tells you what it *is* and why it matters. When you can move fluidly between "I see an unsynchronized shared write" (the symptom), "there is no happens-before edge here" (the diagnosis), and "therefore visibility is unguaranteed and behavior undefined" (the consequence), you have integrated the two chapters into a single understanding — which is precisely the integration this capstone chapter exists to produce. This precision matters because it tells you *exactly* what to do to eliminate a data race — establish a happens-before edge between the conflicting accesses — and it is the definition the race detector implements (it tracks happens-before and flags conflicting accesses not ordered by it). Understanding data races in happens-before terms turns "add some synchronization and hope" into "ensure a happens-before edge connects these specific accesses," which is precise and checkable. The whole practice of eliminating data races is the practice of establishing happens-before edges.

This precise definition also resolves a question that trips up many programmers: "is a benign data race acceptable?" The memory model's answer is unambiguous — there is no such thing as a benign data race in a language where data races are undefined behavior. A race you believe is benign (say, two threads writing the same value, or a racy read whose stale result you think you can tolerate) is still undefined behavior, and the compiler is still licensed to optimize under the no-race assumption, so the "benign" race can be miscompiled into arbitrary behavior. The historical record is full of "benign" races that turned out to be catastrophic under a new compiler version. The rigorous definition thus does more than tell you how to fix races; it tells you that the *category* of "acceptable race" does not exist, which is a stronger and more useful rule than "most races are bad." If two conflicting accesses lack a happens-before edge, they are a bug, full stop, regardless of what values you expect — a bright line the precise definition draws that the informal "unsynchronized access" framing leaves fuzzy.

### 2.4 It prevents the subtlest, hardest concurrency bugs

The bugs rooted in the memory model — reordering surprises, visibility failures, the double-checked-locking trap — are among the hardest in all of software, because they manifest only under specific hardware (often only on weakly-ordered ARM, not x86), specific timing, and specific compiler optimizations. A spin-on-a-plain-flag bug may work perfectly on your x86 laptop and hang forever on an ARM server. Without memory-model understanding, these bugs are utterly baffling — the code "looks correct" and works in your tests. With it, you recognize the missing happens-before edge and fix it. As hardware diversifies (ARM in phones, laptops, and cloud servers), memory-model bugs that x86 masked are increasingly exposed, making this understanding more practically important, not less.

The economics of these bugs are what make them so damaging in practice, beyond their technical subtlety. A memory-model bug that escapes to production has typically survived code review (it looked correct), unit tests (they passed on x86), integration tests (same), and staging (same hardware), so by the time it manifests it is deployed at scale, and it manifests *intermittently* on a *subset* of hardware under *specific* load — the hardest possible thing to reproduce and diagnose. Teams routinely spend weeks chasing such a bug, often misattributing it to hardware faults, cosmic rays, or "flaky infrastructure" before someone with memory-model literacy recognizes the missing edge. The cost is not just the engineering time but the erosion of trust in the system while the intermittent corruption persists. This asymmetry — cheap to prevent (establish the edge), enormously expensive to diagnose after the fact — is the core economic argument for investing in memory-model understanding up front, and it is why the preventive discipline (`-race` in CI, reasoning about edges, testing on ARM) pays for itself many times over relative to the reactive cost of a production memory-model incident.

### 2.5 It is required for correct lock-free programming

Lock-free programming (chapter 02, §1.8) is *entirely* about memory ordering — it is the domain where you manipulate happens-before edges directly via atomics with explicit ordering. You cannot write a correct lock-free stack, queue, or counter without understanding acquire/release semantics and happens-before, because the correctness of lock-free code rests precisely on which reorderings are and are not permitted. The infamous difficulty of lock-free programming is largely the difficulty of getting the memory ordering right. So for anyone doing high-performance concurrent work — and for understanding the lock-free structures in libraries and runtimes — the memory model is not optional but foundational.

Even if you never *write* lock-free code, you will *use* it constantly, and understanding the memory model is what lets you use it correctly and interpret its guarantees. The Go runtime scheduler, the garbage collector, `sync.Map`, channels themselves, and the atomic types are all built on lock-free or low-level memory-ordering techniques; the same is true of the concurrent collections in Java's `java.util.concurrent` and the lock-free structures in database and networking libraries. When you read such a library's documentation and it says "this operation is atomic" or "reads are lock-free but see a consistent snapshot," you can only understand what that promises — and what it does *not* promise — through the memory-model vocabulary of visibility, ordering, and atomicity. A programmer without that vocabulary either over-trusts the library (assuming stronger guarantees than it offers) or over-synchronizes around it (adding redundant locks that defeat its lock-free performance). So the memory model matters for lock-free code even to the programmer who only consumes it, because consuming a lock-free API correctly is itself a memory-model reasoning task.

### 2.6 It is the conceptual bridge to distributed consistency

As §1.10 developed, the memory model and happens-before are the local prototype of distributed consistency models and causal ordering. This is perhaps the single most important reason the topic belongs in a distributed-systems curriculum. The happens-before relation you learn here is *literally the same relation* (Lamport's) that underlies logical clocks, causal consistency, and the ordering of events in distributed systems. Sequential consistency, causal consistency, and eventual consistency are distributed memory models. Mastering happens-before in the shared-memory setting means the distributed consistency material builds on a familiar foundation rather than introducing an alien concept. This chapter is where the central tool of distributed reasoning is first forged.

### 2.7 It underlies the tools you use daily

A concrete, immediate reason the memory model matters is that it is the foundation of the tools you use to find concurrency bugs. The race detector (chapter 03) works by *tracking the happens-before relation* at runtime and flagging conflicting accesses not ordered by it — so its output is meaningless without understanding happens-before, and its power (finding the missing edge, not just observed corruption) is exactly the memory-model definition of a data race. When the detector reports "previous write at X, concurrent read at Y," it is telling you there is no happens-before edge between X and Y, and the fix is to establish one. Similarly, model checkers and deterministic simulators that verify concurrent code operate on the memory model's semantics.

This is directly relevant to the deterministic-simulation-testing approach this project favors: a good simulator models the *permitted* interleavings and (ideally) the permitted reorderings, so that running under it explores executions the memory model allows but that ordinary testing on real hardware rarely produces. Where the race detector observes only what happened, a model checker or exhaustive simulator can *systematically* enumerate the memory model's permitted executions, catching races and ordering bugs on paths that timing-dependent testing would miss. The memory model is the specification these tools check against — they ask, in effect, "over all executions this memory model permits, does any produce an invalid result or an unordered conflicting access?" Building or using such a simulator (as the capstone exercise proposes) is thus the most thorough form of memory-model-aware testing available, and it is the shared-memory prototype of the deterministic simulators used to test distributed protocols, which explore the permitted message interleavings the same way. Understanding the memory model is what lets you build a simulator that explores the *right* set of executions rather than an arbitrary one. Understanding the memory model is therefore not separate from using the tools; it is what makes the tools' output comprehensible and actionable. A programmer who does not understand happens-before can run `-race` but cannot fully interpret or act on its findings.

It is also worth understanding the *limitation* of the race detector, because it shapes how much you can lean on it. The detector is a *dynamic* tool: it observes the happens-before relation of the *executions it actually runs*, so it only flags races on code paths and interleavings that your test run exercised. A race on an untested branch, or one that requires a specific timing your tests never produced, goes unreported — the detector proves the presence of races it saw, never their absence. This is why `-race` is necessary but not sufficient: it is an excellent catcher of races that occur during testing, but a clean `-race` run does not certify race-freedom, only that no race manifested in the observed executions. The complement to the detector is *reasoning* about happens-before edges, which covers all executions, not just the sampled ones. The disciplined workflow uses both: reason about edges to establish correctness in principle, and run `-race` in CI to catch the mistakes your reasoning missed. Treating a green `-race` run as proof of correctness is a subtle over-trust that the detector's dynamic nature does not warrant, and understanding *why* (it samples executions) is part of understanding the tool.

### 2.8 It is the intellectual capstone that unifies the phase

The memory model matters because it is the concept that *unifies* everything in the concurrency-foundations phase into a single coherent theory. Execution units (chapter 01) share memory; synchronization primitives (chapter 02) establish happens-before edges to make that sharing safe; the hazards (chapter 03) are missing edges (data races) or misused edges (deadlock from lock ordering); and the memory model (this chapter) is the formal system in which all of this is defined. Without the memory model, the previous chapters are a collection of rules and patterns; with it, they become a unified theory grounded in the happens-before relation. This unification is intellectually valuable — it turns memorized rules into derivable consequences of a single framework — and practically valuable, because a unified mental model lets you reason about novel situations by returning to first principles (happens-before) rather than searching for a matching rule. The memory model is where the phase's disparate topics reveal themselves as facets of one idea: correct concurrency is the correct establishment of happens-before edges.

### 2.9 It lets you reason about performance vs. correctness trade-offs

The memory model is the framework for the performance-correctness trade-off in concurrent code. Stronger ordering (sequential consistency) is more intuitive and safer but slower (more barriers); weaker ordering (relaxed, acquire/release) is faster but requires more care. Understanding the memory model lets you make these trade-offs deliberately — using the strongest ordering by default for safety, and reaching for weaker ordering only where profiling shows a bottleneck and you can prove correctness. Without this understanding, you either leave performance on the table (never using weaker ordering) or introduce subtle bugs (using weaker ordering incorrectly). The memory model is the map of this trade-off space.

Crucially, the trade-off is not the one novices imagine, which is "safe-but-slow versus fast-but-risky as a wholesale choice for my program." The real trade-off is *localized*: for the vast majority of your code, the strong-ordering default costs essentially nothing measurable (synchronization points are rare relative to computation), so there is no trade-off to make — you simply use the safe default and pay nothing you would notice. The genuine trade-off appears only in the rare, profiled hot path where synchronization overhead is a measured, significant fraction of runtime, and there you *might* consider weaker ordering. So the memory model maps a trade-off space that most programs never need to enter: they live entirely in the "strong ordering, negligible cost" corner. Understanding this prevents the common error of prematurely reaching for weak ordering across a codebase to "make it fast," which sacrifices correctness for a performance gain that, outside the hot path, does not exist. The disciplined stance is to stay in the safe corner by default and enter the trade-off space only where profiling proves the entrance is warranted — treating weak ordering as a scalpel for a specific measured bottleneck, never as a blanket policy.

---

## 3. What happens without it?

Imagine writing concurrent code without understanding the memory model — assuming memory is a simple shared array with instant, ordered visibility. This section catalogs the resulting failures, each a real bug class that memory-model understanding prevents. What makes these failures especially pernicious, compared to the hazards of chapter 03, is that they are often *invisible on the hardware you develop and test on* (typically x86, which is forgiving) and manifest only in production on different hardware (ARM) or under optimized builds — so they routinely pass all tests and appear only after deployment. This deferred, hardware-dependent manifestation is the signature of memory-model bugs and the reason understanding the model (rather than trusting test passes) is the only reliable defense.

### 3.1 The infinite loop on a stale flag

The archetypal memory-model bug: one thread loops `while !done {}` waiting for another to set `done = true`, with `done` an unsynchronized plain variable. Without a happens-before edge, two things can go wrong: the compiler may hoist the read of `done` out of the loop (seeing it unchanged locally) and loop forever on a cached `false`; or the CPU may never propagate the other thread's write to this core's cache in a timely way. The loop runs forever despite `done` having been set. This bug is invisible to naive reasoning ("I set done to true, so the loop should exit") and is a pure visibility/ordering failure. The fix is to establish a happens-before edge — make `done` atomic, or communicate via a channel — but without memory-model understanding, the bug is inexplicable and often "fixed" by accident (adding a print statement that happens to insert a barrier).

The "fixed by accident with a print statement" phenomenon deserves its own warning, because it is one of the most misleading experiences a concurrent programmer can have. When adding a `fmt.Println` or a `time.Sleep` makes the stale-flag loop start terminating, the naive conclusion is "the bug is gone" — but nothing has been fixed; the print or sleep incidentally perturbed timing or inserted an operation that happened to flush the store buffer or defeat the hoisting, so the bug is merely *hidden*. Remove the print (or ship an optimized build, or run on different hardware) and it returns. This is the concurrency equivalent of a Heisenbug: the act of observing (printing) changes the behavior. The lesson is that a "fix" you cannot *explain* in terms of an established happens-before edge is not a fix at all — it is a coincidence that will betray you. Every genuine fix for a visibility bug must point to a specific edge (this atomic, this channel, this lock) that now connects the write to the read; if you cannot name the edge, you have not fixed the bug, you have disturbed it.

### 3.2 Reordering-induced impossible states

Without understanding that writes can be reordered, you reason as if `a = 1; b = 2` in one thread means another thread that sees `b == 2` must also see `a == 1`. But under a relaxed memory model, the writes can become visible in either order, so the other thread can see `b == 2` while `a` is still `0` — an "impossible" state under SC intuition. Code that relies on the ordering of unsynchronized writes (a common naive pattern: "write the data, then write the ready flag") breaks, because the reader can see the flag set before the data. The fix is to establish ordering (release the flag with proper semantics, acquire it on read), but without memory-model understanding, the reader-sees-flag-but-not-data bug is baffling and, worse, may manifest only on weakly-ordered hardware, so it passes all your x86 tests.

### 3.3 The double-checked locking disaster

Without memory-model understanding, the "obvious" optimization of double-checked locking (check the flag without a lock, and only lock-and-initialize if unset) is written naively and is *broken*: a thread can see the flag/reference as set while the initialized object's fields are not yet visible (the publishing write reordered before the constructing writes), so it uses a partially-constructed object — a corruption that manifests rarely and catastrophically. This exact bug afflicted a generation of Java code before the JMM fix, and it recurs whenever someone hand-rolls lazy initialization without understanding publication. The fix is proper synchronization (a `volatile`/atomic flag, or a language primitive like `sync.Once`), but the naive version *looks* correct and works most of the time, making it a classic memory-model trap.

### 3.4 Bugs that only appear on some hardware

Without understanding that different CPUs have different memory models, you test on x86 (strongly ordered, forgiving) and ship, only for the code to fail on ARM (weakly ordered, exposes more reorderings) — a phone, a Mac with Apple Silicon, an AWS Graviton server. The missing happens-before edge that x86's strong ordering accidentally covered is now exposed by ARM's weaker ordering, and the bug appears in production on the new hardware. This is an increasingly common and painful failure mode as ARM proliferates. Without memory-model understanding, "it works on my machine but fails in production" is inexplicable; with it, you recognize that you relied on ordering the memory model does not guarantee, which x86 happened to provide and ARM does not.

The organizational trap this creates is worth flagging because it recurs: teams whose development, CI, and staging environments are *all* x86 have a systematic blind spot, since every gate the code passes through before production shares the same forgiving memory model. The bug is not that any single environment is wrong but that the *pipeline* fails to include the weak-ordering hardware where the bug would surface, so the bug flows unimpeded to production on ARM. The fix is organizational as much as technical: include ARM (or weak-ordering simulation) somewhere in the pipeline — a CI job on ARM runners, a canary deployment on ARM before full rollout — so the pipeline's memory-model coverage matches production's hardware diversity. As fleets become mixed-architecture (x86 and ARM serving the same service), testing only on one architecture is a coverage gap precisely analogous to testing only some of your inputs, and closing it requires deliberately provisioning the hardware the pipeline currently lacks. Recognizing the blind spot as a *pipeline* property, not a per-machine one, is what motivates fixing it at the process level rather than hoping individual developers happen to test on ARM.

### 3.5 Incorrect lock-free code

Without the memory model, attempts at lock-free programming (to avoid lock overhead) produce subtly incorrect code, because lock-free correctness rests entirely on memory ordering. A lock-free queue with the wrong memory ordering on its atomics can lose elements, return stale data, or corrupt its structure — under specific timing on specific hardware. These bugs are extraordinarily hard to find (rare, hardware-dependent, timing-dependent). Without understanding acquire/release and happens-before, lock-free code is a minefield, and the "optimization" of going lock-free introduces bugs far costlier than the lock overhead it saved. This is why the standard advice is to avoid hand-rolled lock-free code without deep memory-model expertise.

The failure modes of incorrect lock-free code are also uniquely insidious because the structure can appear to work while silently corrupting its invariants. A lock-free queue with a missing acquire on the dequeue might return an element whose fields are not yet visible, so the consumer reads a half-initialized element and either crashes or, worse, processes garbage as if it were valid data — a silent correctness failure rather than a loud crash. A lock-free stack with the wrong ordering might occasionally lose a pushed element or, through the notorious ABA problem, corrupt its linked structure so that later operations traverse into freed or wrong memory. These are not the clean "it hangs" failures of the stale-flag bug; they are subtle data-corruption failures that can propagate through a system before anything visibly breaks, making them extraordinarily hard to trace back to the lock-free structure. This is the deeper reason to avoid hand-rolled lock-free code: not merely that it is hard to get right, but that when it is wrong, it fails silently and corruptively, in ways that surface far from the root cause. The well-tested lock-free structures in the standard library and vetted libraries have paid the cost of getting the ordering exactly right; reimplementing them is re-incurring that cost with far less scrutiny.

### 3.6 Trusting the GIL or "it's just a flag" reasoning

Without memory-model understanding, programmers reach for false comforts: "Python has the GIL so I don't need synchronization" (false — the GIL does not make multi-step operations atomic or provide the ordering your logic needs, and it is being removed), or "it's just a boolean flag, reading a stale value is harmless" (false — the stale-flag infinite loop of §3.1 shows visibility failures are real and can hang the program). These rationalizations lead to code that works by luck until it does not. The memory model replaces false comfort with precise reasoning: a shared variable needs a happens-before edge for visibility, period, regardless of its size or the presence of a GIL.

The GIL example is especially instructive because it shows how an *implementation detail* masquerades as a *language guarantee*, which is a trap that recurs across languages. The GIL is a property of the reference CPython implementation, not of the Python language, and it guarantees only that a single bytecode executes without interruption — it says nothing about the atomicity of multi-bytecode operations (`x += 1` is several bytecodes and can be preempted between them) nor about memory ordering. Programmers who "rely on the GIL" are relying on an accident of one implementation, exactly as programmers who "rely on x86" rely on an accident of one hardware architecture. Both mistakes have the same shape: mistaking what an implementation *happens* to provide for what the *contract* guarantees. And both are being undermined by evolution — the GIL is being made optional (free-threaded Python), just as x86's dominance gave way to ARM. The general lesson, which the memory model teaches, is to program against the *specified* guarantees (the language memory model) and never against the incidental behavior of the implementation you happen to run on, because implementations change and the incidental behavior with them.

### 3.7 Inability to reason about or verify concurrent correctness

Without the memory model, the very activity of *verifying* concurrent correctness — by reasoning, by review, or by tooling — becomes impossible, because verification requires a specification to verify against, and the memory model *is* that specification. You cannot prove code correct without knowing what "correct" means, and for concurrent code "correct" means "produces valid results under every execution the memory model permits." Lacking the model, you cannot enumerate the permitted executions (you do not know what reorderings and visibility outcomes are allowed), so you cannot check that all of them are acceptable. You are reduced to running the code and observing, which samples only a vanishing fraction of the permitted executions and, worse, only those that the timing of your particular runs happened to exhibit. This is why memory-model literacy is the dividing line between *hoping* concurrent code works and *knowing* it does: only with the model can you close the gap between the executions you tested and the executions the system may actually produce, and that gap is exactly where concurrency bugs live.

### 3.8 Wasted effort on unnecessary or wrong synchronization

A subtler cost of lacking memory-model understanding is *misapplied* synchronization — either too much or the wrong kind. Without understanding what establishes happens-before, a programmer may add locks where none are needed (e.g., around immutable data that only needs safe publication, or around goroutine-local data that is not shared at all), paying contention and complexity for no benefit. Conversely, they may add synchronization that does not establish the needed edge — a lock around each of two operations that needed one lock across both, or an atomic on one variable when the ordering was needed for another. The result is code that is slower (unnecessary locks) yet still buggy (wrong edges), the worst of both worlds. Understanding the memory model lets you place *exactly* the synchronization needed to establish *exactly* the required happens-before edges — no more (avoiding waste) and no less (avoiding races). Without it, synchronization becomes guesswork, and guessed synchronization tends to be both excessive and insufficient.

### 3.9 The inability to reason about correctness

The deepest consequence of lacking memory-model understanding is the inability to *reason about* concurrent correctness at all, because correctness is defined relative to the memory model. Without knowing what visibility and ordering the model guarantees, you cannot construct a correctness argument — you are reduced to testing (which, as chapter 03 showed, is unreliable for nondeterministic bugs) and hoping. You also cannot use the tools effectively: the race detector reports happens-before violations, which are meaningless without understanding happens-before. Memory-model understanding is the foundation on which all concurrent-correctness reasoning and verification rests; without it, you are building on sand, and the subtlest, most expensive bugs are exactly the ones you cannot reason your way out of.

---

## 4. Side-by-side comparison

Placing the memory-model concepts next to each other clarifies the relationships that this abstract topic makes easy to blur. Read these tables as conceptual maps; if any row is unclear, revisit the corresponding subsection in §1. Because the memory model is abstract, these side-by-side comparisons are especially useful for pinning down distinctions that prose alone leaves fuzzy — the spectrum of consistency models from strong to weak, the precise difference between what SC and relaxed let a reader observe, the exact happens-before edges each Go operation establishes, and the correspondence between memory models and distributed consistency models. Study them as the scaffolding onto which the §1 concepts hang.

A meta-observation about these tables: notice how often the *same* small set of ideas — happens-before, acquire/release, the strong-versus-weak trade-off, and the memory-to-distributed correspondence — reappears across every one of them, viewed from a different angle. This repetition is not redundancy; it is the sign that the chapter rests on a few deep principles rather than many shallow facts. If you find the tables blurring together, that is actually a good sign: it means you are perceiving that the consistency-models table, the acquire/release table, and the distributed-correspondence table are all *projections* of the single underlying structure (the happens-before partial order and the cost of enforcing it globally). The pedagogical aim of presenting the material as several tables rather than one is to let you triangulate the same ideas from multiple directions until they cohere; the payoff is that once they cohere, you no longer need the tables, because you can regenerate any of them from the principles. Use the tables as scaffolding to build the understanding, then discard the scaffolding when the structure stands on its own.

### 4.1 Memory consistency models, strongest to weakest

| Model | Guarantee | Cost | Where |
|---|---|---|---|
| Sequential consistency (SC) | Single global order all agree on; program order preserved | High (barriers everywhere) | The intuitive ideal; some atomics |
| Total Store Order (TSO) | SC except store-load reordering allowed | Moderate | x86 hardware |
| Acquire/release | Pairwise happens-before via release→acquire | Low | C++/Rust atomics; locks internally |
| Relaxed | Atomicity only, no ordering | Lowest | C++/Rust `relaxed` atomics |
| Weakly ordered | Extensive reordering allowed | (hardware) | ARM, POWER hardware |

The key reading: models trade *intuitiveness and cost* against *performance*. SC is easiest to reason about but expensive; weaker models are faster but require the programmer to establish ordering explicitly. The practical strategy (SC-DRF) is to write data-race-free code using synchronization, which earns you SC-*behavior* regardless of the weaker hardware model underneath — so you get to reason as if under SC while the hardware runs fast. You only descend to explicit acquire/release or relaxed when performance demands and you have the expertise.

Reading the table top-to-bottom also reveals a hierarchy of *guarantees*, where each weaker model is a strict subset of a stronger one's promises: SC guarantees everything TSO does plus store-load ordering; TSO guarantees everything acquire/release does plus a global store order; acquire/release guarantees pairwise ordering that relaxed lacks entirely. This nesting means that code correct under a *weaker* model is automatically correct under a *stronger* one (more guarantees cannot hurt), but not vice versa — which is exactly why testing on strong hardware (x86/TSO) fails to catch bugs that only violate the weaker guarantees your code actually depends on. If you reason for the *weakest* model your language permits, your code runs correctly on all stronger implementations; if you reason for a *stronger* model than you are entitled to, you break on weaker ones. This is the table's deepest practical lesson: always reason at the weakest level the language memory model allows, because correctness there implies correctness everywhere, while correctness at a stronger level implies nothing about the weaker hardware you will eventually deploy on.

### 4.2 Sequential consistency vs. relaxed (what a reader can observe)

| Scenario | Under SC | Under relaxed |
|---|---|---|
| Thread writes `a=1; b=2` | Reader sees a before b (or both, or neither) | Reader may see `b=2` while `a=0` |
| Two threads' writes | Single global order all observers agree on | Different observers may see different orders |
| Reasoning method | Consider all interleavings (program order kept) | Must track happens-before edges explicitly |
| Unsynchronized flag | Reader eventually sees the write | Reader may never see the write |

This table makes the relaxed-model surprises concrete: under relaxed ordering, "impossible" states (seeing a later write but not an earlier one) become possible, and there is no single global order. The consequence is that you *cannot* reason about unsynchronized cross-thread access under relaxed models — you must establish happens-before edges. The SC-DRF guarantee rescues you: *if* you synchronize (making the program DRF), you may reason with the SC column even on relaxed hardware.

The most counterintuitive cell in this table is "unsynchronized flag: reader may never see the write" under relaxed, because it violates a deep intuition that "eventually" everything propagates. Programmers often accept that a write might be *delayed* but resist that it might *never* be seen. Yet the relaxed model genuinely permits "never": if the compiler hoists the read into a register once (loop-invariant code motion), the loop reads that register forever and no amount of waiting will help, because the read of memory never happens again. This is qualitatively worse than a delay — it is a permanent, not transient, visibility failure — and it is why the stale-flag loop hangs *forever* rather than merely for a while. Internalizing that relaxed models permit not just reordering and delay but *indefinite* non-visibility is what finally convinces skeptics that "it'll show up eventually" is not a guarantee the model provides. Only a happens-before edge forces the eventual (indeed prompt) visibility that intuition wrongly assumes is automatic.

### 4.3 Happens-before edge-establishing operations (Go)

| Operation | Happens-before edge established |
|---|---|
| Program order (within goroutine) | Earlier statement → later statement |
| `go` statement | Statements before `go` → goroutine's first statement |
| Channel send / receive | Send → corresponding receive completes |
| Channel close / receive | Close → receive that returns (closed) |
| Unbuffered channel receive / send | Receive → corresponding send completes |
| Mutex Unlock / Lock | n-th Unlock → (n+1)-th Lock |
| `sync.Once` Do | The single `f()` → every `Do` return |
| Atomic store / load | Atomic store → atomic load that observes it |
| WaitGroup Done / Wait | Done calls → Wait return |

This is the practical toolkit: these are *all* the ways to establish happens-before in Go, and correct Go concurrency means ensuring every cross-goroutine data communication goes through one of them. If two goroutines communicate data without one of these edges connecting the write to the read, you have a data race. Memorizing this table is memorizing exactly what makes Go concurrency correct.

One nuance the table compresses is that several rows describe *directional* edges whose direction you must get right, not merely their existence. The unbuffered-channel row (receive → send completes) points the *opposite* way from the ordinary send → receive row, because the rendezvous means the sender learns of the receiver rather than only the reverse. The close → receive-returns-closed row is one-directional: the close publishes to receivers, but a receive does not publish back to the closer. Reading the table as a set of *directed* edges — each with a specific "publisher" side and "subscriber" side — rather than as symmetric associations is what lets you correctly answer "will *this* goroutine see *that* goroutine's writes?" The direction determines who sees whom. A common mistake is to treat the edges as bidirectional ("they synchronized, so both see everything"), when in fact each edge carries visibility only in its arrow's direction, and reasoning about visibility requires following the arrows the right way.

### 4.4 Acquire vs. release semantics

| Aspect | Acquire (e.g., Lock, load-acquire) | Release (e.g., Unlock, store-release) |
|---|---|---|
| Barrier direction | Later ops cannot move before it | Earlier ops cannot move after it |
| Mnemonic | Keeps subsequent ops *in* (after) | Pushes prior ops *out* (before, visible) |
| Role in critical section | Entry: subscribe to published writes | Exit: publish accumulated writes |
| Pairing | Reads what a release published | Publishes for a matching acquire |

Acquire and release are the two halves of a happens-before edge: a release publishes (everything before it becomes visible), and a matching acquire subscribes (everything after it sees the published writes). Together they bracket a critical section correctly. This asymmetric-barrier framing is the precise mechanism behind "unlock publishes, lock subscribes."

Reading this table alongside the memory-consistency-models table (§4.1) clarifies where acquire/release *sits*: it is one specific rung on the strength ladder, weaker than SC but far stronger than relaxed, and it is the rung that *exactly* matches what critical sections and publication need. This is not a coincidence but a design convergence — locks and the publication pattern are the overwhelmingly common synchronization needs, and acquire/release is the minimal ordering that serves them, so hardware and languages provide acquire/release as a first-class, well-optimized primitive. When you see `acquire` and `release` named explicitly in C++/Rust, you are naming this precise rung; when you use a Go mutex or channel, you are getting acquire/release semantics (or stronger) without naming them. The table's value is showing that the two halves are not independent options but a *matched pair* defining one rung, and that this rung is the workhorse of practical concurrency — strong enough for correctness in the common cases, weak enough to be cheap.

### 4.5 Memory model vs. distributed consistency model

| Aspect | Memory model | Distributed consistency model |
|---|---|---|
| Question answered | When is a write visible across *cores*? | When is a write visible across *nodes*? |
| Substrate | Shared memory, caches, buffers | Network, replicas, no shared memory |
| Strong model | Sequential consistency | Linearizability / sequential consistency |
| Causal model | Happens-before ordering | Causal consistency |
| Weak model | Relaxed | Eventual consistency |
| Ordering tool | Synchronization primitives (locks, atomics) | Logical clocks (Lamport, vector) |
| Global clock? | No (cores) | No (nodes) |

This table is the bridge to the rest of the curriculum: the memory model and distributed consistency are the *same question* at different scales, and the happens-before relation is the shared backbone. The difference is the substrate (memory vs. network) and thus the mechanism for establishing ordering (cheap synchronization primitives vs. reconstructed logical clocks over an unreliable network). Recognizing this correspondence is why this chapter is the conceptual foundation for distributed consistency.

The one row that most reveals the depth of the correspondence is "global clock? No" for both settings. It is not merely that cores and nodes lack a global clock as an implementation limitation; it is that the *absence of a global clock is the defining condition* that makes both problems hard and makes happens-before necessary. If cores shared a perfect global clock and instantaneous memory, there would be no memory model to speak of — every write would be timestamped and instantly visible in timestamp order. If nodes shared a perfect global clock and instantaneous, reliable messaging, distributed consistency would be trivial. Happens-before exists *because* neither setting has that luxury: it is the substitute for the global clock, an ordering built from causality rather than from time. Seeing that both fields are fundamentally about "ordering without a global clock" is the unifying realization the table encodes, and it is why the same person (Lamport) and the same relation (happens-before) address both — the underlying problem is identical, and it is the impossibility of a shared global clock that creates it.

### 4.6 Language memory-model choices

| Language | Atomics ordering | Publication tool | Notes |
|---|---|---|---|
| Go | Sequentially consistent | Channels, `sync.Once`, atomics | SC-DRF; channel-centric |
| Java | `volatile` = SC; j.u.c.atomic | `volatile`, `final`, `synchronized` | JSR-133 revised model |
| C++ | Full spectrum (relaxed→seq_cst) | `std::atomic` with explicit ordering | Maximum control & danger |
| Rust | Full spectrum (like C++) | `std::sync::atomic`, ownership | Ownership prevents many races |

A useful way to hold this table is that it reflects a design philosophy choice with real consequences for how much memory-ordering care a language demands of you. In Go and Java, the "just use the default" advice is genuinely safe: their atomics/volatiles are sequentially consistent, so you rarely think about ordering, at a small performance cost. In C++ and Rust, the default (`seq_cst`) is also safe, but the *option* to use weaker orderings is ever-present and tempting for performance, which shifts more responsibility (and risk) onto the programmer. So the table is not just trivia — it tells you, for the language you use, whether memory ordering is something you can mostly ignore (Go, Java) or something you must actively manage in performance-sensitive code (C++, Rust). Knowing where your language sits calibrates how much of this chapter's ordering detail you must keep at your fingertips day to day.

The "publication tool" column also encodes a subtle point about how much each language leans on *the type system* versus *convention* to keep publication safe. Rust is the outlier: its ownership and borrow-checking system prevents data races *at compile time* by ensuring that mutable access is exclusive and shared access is immutable, so many of the bugs this chapter warns about are simply *unrepresentable* in safe Rust — the compiler rejects them. Go, Java, and C++ rely on the programmer to establish edges correctly, with the race detector (Go) or sanitizers (all) as a runtime safety net rather than a compile-time guarantee. This is a genuinely different point on the safety spectrum: Rust moves race-freedom from a discipline you must maintain to an invariant the compiler enforces, at the cost of a steeper learning curve and more restrictive code. Knowing whether your language *prevents* races (Rust) or merely *helps you detect* them (Go, Java, C++) tells you where the burden of correctness sits — on the compiler or on you — and thus how much of the vigilance this chapter counsels is your personal responsibility versus the toolchain's.

The languages cluster into two philosophies: *safe defaults* (Go, Java: strong/SC atomics, less footgun) versus *maximum control* (C++, Rust: full ordering spectrum, expert power and danger). Go and Java trade some performance for simplicity and safety; C++ and Rust give experts the tools for maximum performance at the cost of more ways to err. Rust additionally uses its ownership system to prevent many data races at compile time, a distinctive approach. Knowing your language's choice tells you how much memory-ordering care it demands of you.

---

## 5. How it works — step by step

This section walks through ten examples illustrating memory-model concepts in Go and Java. Because memory-model bugs are hardware- and timing-dependent, some examples show code that is *incorrect* (and explain why) alongside the correct version — the contrast is the lesson. Run the Go examples under `-race` where noted; the detector flags the missing happens-before edges that cause these bugs.

A caution specific to this chapter's examples: unlike most code you run, the *broken* examples here may not fail reliably (or at all) on your machine, because whether a reordering or visibility failure manifests depends on the compiler's optimizations and the hardware's memory model. A broken example might work on your x86 laptop and fail only on ARM, or fail only with optimizations enabled, or fail only once in millions of runs. This is not a flaw in the examples — it *is* the lesson: memory-model bugs are precisely the ones that hide from testing, which is why you must rely on the race detector (which flags the *pattern* regardless of manifestation) and on reasoning about happens-before edges. So when a broken example does not obviously fail for you, do not conclude it is fine — run it under `-race`, which will flag the missing edge, and understand *why* it is broken even if you cannot make it misbehave on demand. This inability to reliably reproduce is the whole reason the memory model and its tooling exist.

### 5.1 The broken spin-on-a-flag (visibility failure)

This is the archetypal memory-model bug. One goroutine spins on a plain boolean flag another sets. Without a happens-before edge, the spinner may never see the write (compiler hoists the read, or the write never propagates), looping forever. Run under `-race` and the detector flags the data race.

```go
// BROKEN: data race on `done`; may loop forever. Run with: go run -race main.go
package main

import (
	"fmt"
	"time"
)

func main() {
	var done bool // plain variable — NO happens-before edge

	go func() {
		time.Sleep(10 * time.Millisecond)
		done = true // unsynchronized write
	}()

	for !done { // unsynchronized read: may never see the write (may spin forever)
	}
	fmt.Println("done observed") // may never print
}
```

The bug is a missing happens-before edge between the write `done = true` and the reads `!done`. Without it, the memory model gives *no guarantee* that the spinning goroutine ever observes the write — the compiler may hoist the read out of the loop (reading `done` once, before the write, and looping forever on the cached `false`), or the CPU may not propagate the write to the spinning core promptly. This is not hypothetical; it happens in practice, especially with optimizations enabled. Critically, `go run -race` reports a data race here, correctly identifying the missing happens-before edge as the bug — even though on a given run the loop might happen to exit (the detector flags the *pattern*, not just the hang).

This example is the single most important one in the chapter because it destroys the most dangerous piece of naive intuition: the belief that "I set the variable to true, so the reader will see true." That belief assumes instant, guaranteed visibility — the shared-array mental model — which the memory model does not provide. The reader will see the write *only if* a happens-before edge connects the write to the read, and here there is none. Seeing this program hang (or seeing `-race` flag it) is often the moment a programmer truly internalizes that visibility is *not automatic* — that it must be *established* by synchronization. Every other memory-model concept follows from grasping this: if you accept that a plain shared write is not guaranteed visible, then you understand why happens-before edges, acquire/release, and barriers exist (to establish that visibility) and why data races are bugs (missing edges). If you do not accept it, none of the rest will make sense. So this example is worth running and truly absorbing before proceeding.

A worthwhile experiment when studying this example is to run it *both* ways — with optimizations and without, on x86 and (if available) on ARM — and to observe how unreliably it fails. Depending on the Go version, build flags, and hardware, the loop may exit promptly, may hang forever, or may hang only sometimes. This variability is not noise to be annoyed by; it is the *demonstration*. A bug that hangs on one build and terminates on another, from the *same source code*, is the visceral proof that the source text does not determine the concurrent behavior — the compiler and hardware do, within the latitude the memory model grants. Once you have seen the same racy program behave differently across builds and machines, the abstract claim "you cannot rely on ordering the memory model does not guarantee" becomes concrete lived experience, and you will never again trust that "I set the flag, so the reader sees it." The unreliability *is* the lesson, and provoking it deliberately is more instructive than any amount of reading about it.

### 5.2 Fixing the flag with an atomic (establishing the edge)

The fix is to establish a happens-before edge by making the flag atomic. An atomic store-then-load establishes the edge, guaranteeing the spinner sees the write (and preventing the compiler from hoisting the read). This passes `-race` and terminates.

```go
// FIXED: atomic establishes a happens-before edge. Run with: go run -race main.go
package main

import (
	"fmt"
	"sync/atomic"
	"time"
)

func main() {
	var done atomic.Bool // atomic — establishes happens-before

	go func() {
		time.Sleep(10 * time.Millisecond)
		done.Store(true) // atomic store (release): publishes
	}()

	for !done.Load() { // atomic load (acquire): subscribes — will observe the store
	}
	fmt.Println("done observed") // guaranteed to print
}
```

The atomic `Store`/`Load` pair establishes the happens-before edge: the store (with release semantics) publishes, and the load (with acquire semantics) subscribes, so the spinner is guaranteed to eventually observe the write, and the compiler cannot hoist the atomic load. This is the minimal fix for the visibility failure — the atomic on the flag carries the happens-before guarantee. Note that in idiomatic Go, you would more likely use a *channel* to signal completion (which also establishes the edge and is clearer), but the atomic version directly illustrates that the fix is "establish a happens-before edge on the shared flag."

There is a subtle but important point about *why* the atomic prevents the compiler from hoisting the read, beyond the visibility guarantee. The compiler is permitted to assume no data races and to optimize accordingly (caching a plain variable in a register, hoisting a read out of a loop) — which is exactly what breaks the plain-flag version. An atomic access is *not* a plain access; the compiler must treat it as a synchronization point and cannot cache or hoist it, because doing so would violate the atomic's ordering guarantees. So the atomic fixes the bug on *two* levels: at the hardware level, it emits the barrier that forces the write's visibility across cores; at the compiler level, it forbids the optimizations (register caching, hoisting) that would otherwise prevent the read from ever observing the write. Both the compiler and the hardware are constrained by the atomic, which is why the atomic version terminates while the plain version may not. Understanding that memory-model bugs have *both* a compiler dimension and a hardware dimension — and that atomics (and locks) address both — is key to reasoning about why the fixes work.

### 5.3 Fixing the flag with a channel (the idiomatic way)

Go's idiomatic solution uses a channel, whose send-happens-before-receive edge both signals completion and publishes any data. This is clearer than the atomic and is the "share memory by communicating" approach.

```go
// IDIOMATIC: channel establishes the happens-before edge cleanly.
package main

import (
	"fmt"
	"time"
)

func main() {
	done := make(chan struct{})

	go func() {
		time.Sleep(10 * time.Millisecond)
		// ... do work, produce results ...
		close(done) // close happens-before the receive below returns
	}()

	<-done // receive: establishes happens-before with the close; no spinning
	fmt.Println("done observed") // guaranteed; and any data written before close is visible
}
```

The channel receive `<-done` establishes a happens-before edge with the `close(done)`, guaranteeing not only that the main goroutine observes completion but also that any data the worker wrote *before* closing is visible to main. This is the memory-model reason "share memory by communicating" works: the channel operation bundles the happens-before edge with the communication, so data transferred (or signaled) via a channel is automatically visible without separate synchronization. It is also more efficient than spinning (the receiver blocks rather than busy-waiting) and clearer in intent. This is why channels are Go's primary happens-before-establishing mechanism.

There is also a liveness advantage to the channel version that complements its correctness, and the two are worth distinguishing. The atomic-spin version (§5.2) is *correct* — it establishes the edge — but it *busy-waits*, burning a CPU core spinning on the load until the flag changes, which wastes energy and can starve other goroutines of scheduler time. The channel receive, by contrast, *blocks*: the receiving goroutine is descheduled and consumes no CPU until the send (or close) wakes it, so the same correctness is achieved without the busy-wait. This is a general pattern worth internalizing: atomics and spinning give you correctness with active waiting, while channels and blocking primitives give you correctness with passive waiting, and passive waiting is almost always preferable unless the wait is expected to be vanishingly short (in which case spinning can avoid the descheduling overhead). So the channel is not merely idiomatic and correct but also more *efficient* for the common case of waiting an unpredictable or non-trivial amount of time, because it lets the scheduler put the waiter to sleep rather than having it spin. Choosing the blocking primitive over the spin is a resource-efficiency decision layered on top of the shared correctness both provide.

Compare the three fixes (atomic, channel, and a mutex-protected flag) to appreciate that they are all *the same idea* — establish a happens-before edge — expressed through different mechanisms. The atomic (§5.2) establishes the edge on the flag variable directly. The channel (this example) establishes it on the send/receive, additionally bundling data transfer and avoiding the busy-wait. A mutex-protected flag would establish it on unlock/lock. All three make the spinner's read guaranteed to observe the writer's write, because all three insert the happens-before edge (and, underneath, the memory barrier) that the plain-flag version lacked. Which to choose depends on the situation: a channel for signaling completion and transferring data (idiomatic, clearest, no busy-wait); an atomic for a simple lock-free flag; a mutex if the flag is part of a larger critical section. The unifying insight — the one to carry away — is that they are interchangeable *at the level of establishing the happens-before edge*, and the choice among them is about ergonomics and efficiency, not about whether the edge is established. Seeing them as three expressions of one concept is a sign of genuine memory-model understanding.

This unifying view pays off directly when you debug: if a shared variable is misbehaving, the diagnostic question is not "which primitive should I use?" but "is there *any* happens-before edge connecting this write to this read?" — and the answer is primitive-agnostic. You look for an edge of *any* kind (channel, mutex, atomic, WaitGroup, `go`, `Once`) on the path between the conflicting accesses; if none exists, you have found the bug regardless of which primitives happen to be sprinkled around the code. This is why experienced concurrent debuggers do not fixate on the specific primitives in use but trace the *edges*: a program can be festooned with mutexes and channels and still race if none of them connects the *specific* pair of accesses that conflict. The three-fixes-one-idea insight, applied to debugging, becomes "find the missing edge, then choose any mechanism to supply it" — the diagnosis is about the edge's absence, and only the remedy involves picking a particular primitive. Holding the concept at the level of edges rather than primitives is what lets you both find and fix these bugs efficiently.

### 5.4 The reordering surprise (store-store visible out of order)

This example illustrates that unsynchronized writes can be observed out of order. One goroutine writes data then a flag; another reads the flag then the data. Without proper ordering, the reader can see the flag set but the data stale — a reordering surprise. (This may only manifest on weakly-ordered hardware; the point is that the memory model *permits* it.)

```go
// BROKEN: relies on write ordering the memory model does not guarantee.
package main

import "sync/atomic"

var data int          // plain
var ready atomic.Bool // atomic flag

func producer() {
	data = 42           // (1) write data (plain)
	ready.Store(true)   // (2) publish flag (atomic release)
}

func consumer() {
	for !ready.Load() { // (3) wait for flag (atomic acquire)
	}
	_ = data // (4) read data — with the atomic release/acquire, this IS safe here
}
// Because ready.Store is a release and ready.Load is an acquire, the write to
// `data` (before the release) IS guaranteed visible after the acquire. This
// version is actually CORRECT in Go (SC atomics). The BROKEN version would use
// a PLAIN bool for `ready`, giving no ordering — then `data` could be stale.
```

This example is subtle and instructive. With an *atomic* `ready` (as written), the code is actually *correct* in Go: the atomic store-release publishes everything before it (including `data = 42`), and the atomic load-acquire subscribes, so `data` is guaranteed visible after the flag is observed. The *broken* version — the one that illustrates the reordering surprise — would use a *plain* `bool` for `ready`, which establishes no happens-before edge; then the write to `data` and the write to `ready` could be reordered or become visible out of order, so the consumer could see `ready == true` while `data` is still `0`. The lesson: the atomic on the flag is what carries the ordering for the *data*; a plain flag gives no ordering, and the "write data then set flag" pattern is only safe when the flag is atomic (or the whole thing is under a lock).

This example rewards a moment of reflection on *why* the atomic on `ready` protects the plain `data` that is not itself atomic. It seems almost magical that making one variable atomic fixes a visibility problem for a *different*, non-atomic variable. The resolution is the release/acquire ordering: the atomic store to `ready` has release semantics, which means all writes *before* it in program order — including the plain write `data = 42` — are guaranteed to complete and become visible before the store to `ready` is visible; and the atomic load of `ready` has acquire semantics, which means all reads *after* it — including the plain read of `data` — are guaranteed to see everything published before the release. So the atomic flag is a *carrier*: it does not make `data` atomic, it *orders* `data`'s write relative to the flag, and that ordering is exactly the happens-before edge the consumer's read of `data` needs. This carrier role is the single most important thing to understand about publication: you make the *flag* (or pointer) atomic, and it drags the visibility of *all the plain data written before it* along with it. Grasping this is what lets you publish arbitrarily large structures with a single atomic on the flag, rather than needing every field to be atomic.

### 5.5 The publication pattern done correctly

This is the canonical safe-publication pattern: build data, then publish a pointer to it via an atomic; readers atomically load the pointer and, if non-nil, safely read the fully-constructed data. The atomic pointer carries the happens-before edge for the whole structure.

```go
// Safe publication: atomic pointer carries the happens-before edge for the data.
package main

import (
	"fmt"
	"sync"
	"sync/atomic"
)

type Config struct {
	Timeout int
	Retries int
}

var current atomic.Pointer[Config] // atomically-published pointer

func publish(c *Config) {
	current.Store(c) // release: everything used to build *c is published
}

func read() *Config {
	return current.Load() // acquire: the loaded *Config is fully visible
}

func main() {
	publish(&Config{Timeout: 30, Retries: 3})
	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c := read()
			if c != nil {
				_ = c.Timeout + c.Retries // safely read fully-constructed Config
			}
		}()
	}
	wg.Wait()
	fmt.Println("all readers saw a consistent Config")
}
```

This pattern — atomically publish a pointer to an immutable structure — is the correct way to share read-mostly data that changes occasionally, and it is the memory-model-safe alternative to a mutex for this case (readers are lock-free). The atomic `Store` of the pointer (release) publishes the entire `Config` it points to; the atomic `Load` (acquire) guarantees the loaded `Config`'s fields are fully visible. Because the `Config` is *immutable* after publication (readers never modify it; updates publish a *new* `Config`), there are no data races on its fields. This is the copy-on-write / immutable-snapshot approach (chapter 02, §4.4's "single atomic pointer swap"), and it is exactly how safe publication of read-mostly data works. It also directly illustrates why atomics carry ordering for the *pointed-to data*, not just the pointer.

A detail in this example that rewards attention is the handling of the nil case (`if c != nil`), which is not defensive boilerplate but a correctness necessity of the lock-free read path. Because readers load the pointer without a lock, they may load it *before* the first publisher has stored anything, observing the zero value (nil). The nil check makes this observable-but-valid state safe to handle rather than a crash. This illustrates a general property of lock-free publication: readers must be prepared to observe the "not yet published" state, because there is no lock forcing them to wait for publication. In the mutex alternative, a reader blocked on the lock would wait until the writer released it, so it would never see a pre-publication state; the lock-free reader trades that blocking for the obligation to handle the empty state gracefully. Recognizing that "lock-free readers may see the pre-initialized state, and must handle it" is part of designing correct lock-free publication — the absence of blocking means the absence of the guarantee that publication has already happened when you read, so the read path must tolerate both outcomes.

The immutability of the published `Config` is what makes this pattern so clean, and it is worth understanding precisely why. Because the `Config` is never mutated after publication, there is never a *write* to it concurrent with the readers' reads — and a data race requires at least one write. So after the single publishing write (the atomic pointer store), the `Config` is read-only, and read-only shared data has no data races by definition. The only synchronization needed is the *one* happens-before edge at publication (the atomic store→load), which guarantees readers see the fully-constructed `Config`; after that, unlimited readers can read it freely with no further synchronization. To *change* the config, you do not mutate it (which would race with readers) — you build a *new* immutable `Config` and atomically swap the pointer, so old readers keep using their old snapshot and new readers get the new one, with no reader ever seeing a partially-updated config. This immutability-plus-atomic-publication pattern is one of the most elegant and important in concurrent programming: it reduces all the memory-model reasoning to a single publication edge, and it scales to any number of lock-free readers. It is also the local prototype of how distributed systems handle read-mostly data via versioned, immutable snapshots.

### 5.6 sync.Once — correct lazy initialization

`sync.Once` encapsulates the correct memory-model-safe lazy initialization, establishing the happens-before edge that guarantees the initialized state is fully visible to all callers. It is the right tool where a hand-rolled double-checked lock would be a memory-model trap.

```go
// sync.Once: memory-model-safe lazy init (correct double-checked locking).
package main

import (
	"fmt"
	"sync"
)

type Resource struct{ data []int }

var (
	once     sync.Once
	resource *Resource
)

func get() *Resource {
	once.Do(func() {
		// Build the resource. once.Do guarantees this happens-before
		// every Do return, so all callers see the fully-built resource.
		resource = &Resource{data: []int{1, 2, 3}}
	})
	return resource
}

func main() {
	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := get()
			_ = len(r.data) // guaranteed to see the fully-initialized resource
		}()
	}
	wg.Wait()
	fmt.Println("all callers saw the initialized resource")
}
```

`sync.Once` guarantees the memory-model property that hand-rolled double-checked locking gets wrong: the single execution of the initializer *happens-before* every `Do` return, so every caller — including those taking the fast path after initialization — is guaranteed to see the *fully-constructed* resource, with all its fields visible. Internally, `Once` uses an atomic flag with the proper ordering plus a mutex, establishing exactly the happens-before edge needed. This is why you use `sync.Once` rather than rolling your own lazy init: it encapsulates the correct memory barriers, sparing you the double-checked-locking trap. The lesson is general: prefer language-provided primitives for publication and lazy init, because they get the memory ordering right.

Beyond correctness, `sync.Once` embodies a design principle worth generalizing: *make the safe path the easy path*. Using `Once` is actually *less* code than hand-rolling double-checked locking (no manual flag, no manual lock, no re-check), so the correct choice is also the more convenient one — the programmer is nudged toward safety by ergonomics. This is the same principle that makes channels succeed: when the library designer arranges that the simplest way to express an intent (lazy init, data transfer) is also the memory-model-correct way, correctness stops depending on the programmer's expertise and starts depending on their laziness, which is a far more reliable foundation. The broader lesson for anyone building concurrency abstractions — which this curriculum will ask you to do — is to design them so the obvious usage is the correct usage, encapsulating the subtle memory ordering inside the primitive where it cannot be gotten wrong. `sync.Once` is a small but perfect example: it took the tempting-but-dangerous DCL optimization and packaged it so that reaching for the optimization automatically reaches for its correct implementation.

Notice the crucial phrase "including those taking the fast path after initialization." `sync.Once` is efficient precisely because, after the first call, subsequent calls take a fast path (an atomic check) that does not acquire the mutex — yet they *still* get the correct visibility guarantee, because the atomic check establishes the happens-before edge with the initializer. This is exactly what naive double-checked locking *tries* to do (a fast unlocked check) but gets *wrong* (the check is racy and the publication unordered). `sync.Once` achieves the double-checked-locking *goal* (fast path after init, no lock on the common case) with correct memory ordering, which is why it is the right tool: it is the correctly-implemented version of the very optimization that, hand-rolled, is a classic bug. Understanding this — that `Once` *is* correct double-checked locking, encapsulated — clarifies both why hand-rolled DCL is tempting (the fast path is genuinely valuable) and why you should never write it yourself (getting the ordering right is subtle, and `Once` already did).

A further guarantee of `sync.Once` that is easy to overlook is its handling of the initializer *panicking or the concurrent-call ordering*. If the function passed to `Do` panics, `Once` still considers the `Do` "used" — it will not retry the initializer on a subsequent call — which is a deliberate semantic you must account for (if initialization can fail and you want retries, `Once` is the wrong tool, or you need the newer `OnceFunc`/`OnceValue` helpers or your own logic). And if multiple goroutines call `Do` concurrently before initialization completes, exactly one runs the function while the others *block* until it finishes, so no caller ever proceeds with an uninitialized resource — the blocking is what makes the guarantee "every `Do` return sees the fully-initialized state" hold even for the very first concurrent burst. These details matter because they are precisely the corner cases a hand-rolled double-checked lock gets wrong: the naive version neither blocks concurrent first-callers correctly nor has a defined panic semantic. `Once` having thought through these cases is another reason to use it rather than reimplement it — the fast-path visibility is only the most visible of the several subtle guarantees it bundles.

### 5.7 The broken double-checked locking (for contrast)

For contrast, this sketch shows the *broken* naive double-checked locking that motivates `sync.Once` and Java's `volatile`. The bug is a missing happens-before edge on the fast path.

```go
// BROKEN double-checked locking (illustrative — do NOT do this).
package main

import "sync"

type Resource struct{ data []int }

var (
	mu       sync.Mutex
	resource *Resource // PLAIN pointer — the bug
)

func getBroken() *Resource {
	if resource == nil { // (1) fast-path check WITHOUT lock — data race + no ordering
		mu.Lock()
		if resource == nil { // (2) re-check under lock
			resource = &Resource{data: []int{1, 2, 3}} // (3) construct + publish
		}
		mu.Unlock()
	}
	return resource // may return a partially-constructed resource!
}
// BUG: the fast-path read (1) is unsynchronized (data race), and even ignoring
// that, the write (3) that publishes `resource` can be reordered before the
// writes constructing the Resource, so another goroutine on the fast path can
// see `resource != nil` while its `data` field is not yet visible → corruption.
// FIX: use sync.Once (§5.6), or make `resource` an atomic.Pointer.
```

The broken version has two related defects. First, the fast-path read `resource == nil` is *unsynchronized* — a data race with the write under the lock (the race detector flags it). Second, and more subtly, even setting aside the race, the write that publishes `resource` (making it non-nil) can be reordered *before* the writes that construct the `Resource`'s fields, so a goroutine on the fast path can observe `resource != nil` while the `data` field is still un-initialized — it uses a partially-constructed object. This is the exact double-checked-locking bug that plagued Java (§1.8, §7c). The fix is to establish the happens-before edge on the publication — use `sync.Once` (§5.6) or an `atomic.Pointer` for `resource`, both of which ensure the constructing writes happen-before the publishing write is observed. This example is the concrete demonstration of why publication needs proper memory ordering.

The second defect is the more instructive one, because it is the pure memory-model bug (the first defect, the racy read, would be caught by `-race`, but the reordering issue is the deeper problem the memory model exposes). Trace it: the goroutine under the lock does `resource = &Resource{data: ...}`, which is really two steps — allocate and construct the `Resource` (writing its `data` field), then write the pointer into `resource`. The memory model permits these two writes to become visible to *other* goroutines in either order (they are ordered within the constructing goroutine, but not across goroutines without a publishing edge). So a fast-path goroutine can observe the *pointer* write (seeing `resource != nil`) *before* the *field* write (so `data` is still the zero value), and it skips the lock, returns the pointer, and reads a `Resource` whose `data` is not yet there. This is why publication requires an edge that orders the constructing writes *before* the publishing write is observable — which `sync.Once` and `atomic.Pointer` provide (their release-store publishes everything before it, including the field writes). This trace is the precise mechanism of the double-checked-locking bug, and reproducing it clarifies why "just check the pointer without a lock" is unsafe even setting the data race aside: the reordering of construction versus publication is the fundamental defect.

It is worth noting *why* the re-check under the lock (step 2) does not save the broken version, since beginners often assume the double lock makes it safe. The inner check-and-initialize *is* correctly synchronized among the goroutines that take the slow path — they all go through the mutex, so their construction and publication are properly ordered relative to each other. The defect is entirely on the *fast path*: a goroutine that finds `resource != nil` at step 1 skips the lock entirely and thus obtains *no* happens-before edge to the constructing writes, so it can see the pointer without seeing the fields. The mutex protects the writers from each other but establishes no edge to the lock-free *readers*. This is the crux: double-checked locking's whole premise is to *avoid* the lock on the common (already-initialized) path, but that avoided lock is exactly the happens-before edge the reader needs, so the optimization removes the very thing that made publication safe. You cannot have both "no lock on the fast path" and "correct publication" unless the fast-path check itself is a synchronizing (atomic/volatile) read — which is precisely what `sync.Once` and the `volatile`-flag fix supply. The re-check under the lock is a red herring; the bug lives on the unlocked path.

### 5.8 Java volatile for the publication flag

In Java, the `volatile` keyword gives a variable the memory-ordering (happens-before) semantics that a plain variable lacks, fixing the spin-on-flag and publication bugs. This example shows the volatile flag pattern.

```java
// Java: volatile establishes happens-before for the flag and the data before it.
public class Publisher {
    private int data = 0;
    private volatile boolean ready = false; // volatile: establishes happens-before

    // Producer thread
    void produce() {
        data = 42;      // (1) write data (plain)
        ready = true;   // (2) volatile write (release): publishes data too
    }

    // Consumer thread
    int consume() {
        while (!ready) { // (3) volatile read (acquire): subscribes
        }
        return data;     // (4) guaranteed to see data == 42
    }
}
```

Java's `volatile` is the direct analog of a sequentially-consistent atomic: a volatile write happens-before every subsequent volatile read of the same variable, so the pattern "write data, then volatile-write the flag; volatile-read the flag, then read data" is correct — the volatile write of `ready` publishes the preceding write of `data`, and the volatile read subscribes. Without `volatile` (a plain boolean), this is the broken spin-on-flag / reordering bug: the consumer might loop forever or see `ready == true` with `data == 0`. `volatile` is Java's tool for exactly this publication pattern, and its correct semantics were one of the central fixes of the JSR-133 memory-model revision. It is the Java equivalent of Go's `atomic.Bool` for a flag.

An instructive contrast between the Java and Go examples is *how the language exposes the same underlying guarantee*. Java bolts the semantics onto the *variable declaration* with the `volatile` keyword — the variable is permanently marked, and every access to it is automatically ordered — whereas Go attaches the semantics to the *operation* via the `atomic.Bool` type and its `Load`/`Store` methods, so you must use the atomic methods rather than plain access. Both approaches establish the same happens-before edge, but the ergonomics differ: Java's keyword makes it impossible to accidentally do a plain access to a volatile variable (all accesses are volatile), while Go's method-based approach makes the synchronization *visible at each use site* (you see `.Load()` and `.Store()` in the code) at the cost of being able to accidentally bypass it if you held the raw value. Neither is strictly better; they reflect different language philosophies about whether ordering is a property of the *data* (Java) or of the *operation* (Go). Recognizing that these are two surface syntaxes for the same memory-model guarantee helps you translate publication patterns between the languages and see past the syntactic difference to the shared underlying edge.

A common misunderstanding worth correcting is that `volatile` provides *atomicity* for compound operations — it does not. `volatile` provides *visibility and ordering* (the happens-before edge) but not atomicity for read-modify-write: `volatileCounter++` is still three operations (load, add, store) and can still lose updates under concurrency, because `volatile` does not make the increment indivisible. For atomic compound operations on a single variable, Java provides `java.util.concurrent.atomic` classes (`AtomicInteger`, etc.) with methods like `incrementAndGet` and `compareAndSet`. So `volatile` and atomic operations serve different needs: `volatile` for the *publication/flag* pattern (visibility of a value written by one thread and read by others), and the atomic classes for *atomic updates* (indivisible read-modify-write). Conflating them — expecting `volatile` to make `counter++` safe — is a classic Java concurrency bug, exactly parallel to the Go/general lesson that visibility (an edge) and atomicity (indivisibility) are distinct guarantees, and you need the right tool for each.

### 5.9 Demonstrating happens-before via WaitGroup

This example shows that `sync.WaitGroup` establishes happens-before: writes by worker goroutines before `Done` are visible to the main goroutine after `Wait`, so main can safely read the workers' results without further synchronization.

```go
// WaitGroup establishes happens-before: Done → Wait publishes workers' writes.
package main

import (
	"fmt"
	"sync"
)

func main() {
	results := make([]int, 5) // each worker writes a distinct index

	var wg sync.WaitGroup
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()          // Done happens-before Wait returns
			results[idx] = idx * idx // write to a distinct index (no overlap)
		}(i)
	}
	wg.Wait() // Wait returns after all Done: all workers' writes are visible

	fmt.Println(results) // safe to read; no data race, writes are visible
}
```

This is safe — and race-free under `-race` — for two reasons that together illustrate happens-before. First, each worker writes a *distinct* index of `results`, so there is no conflicting access between workers (no data race among them). Second, the `WaitGroup` establishes a happens-before edge: each worker's `Done` happens-before `Wait` returns, so all the workers' writes are guaranteed visible to `main` after `Wait`. Without the `WaitGroup` edge, `main` reading `results` would be a data race (unsynchronized read of what the workers wrote). The `WaitGroup` is thus not just a completion-counter but a *publication mechanism*: it makes the completed workers' writes visible to the waiter, which is exactly why it is safe to read `results` after `Wait`.

The "distinct index" detail is essential and worth not glossing over. If the workers had instead all written to the *same* index (or appended to a shared slice, or incremented a shared counter), the `WaitGroup` would *not* save them: `WaitGroup` establishes happens-before between each worker's Done and the Wait, but it establishes *no* edge *among the workers themselves* while they run concurrently. So concurrent writes by different workers to the same location would be a data race that the WaitGroup does not prevent — the WaitGroup only publishes to the *waiter*, not among the concurrent workers. This is a subtle and important point: a synchronization mechanism establishes specific happens-before edges (here, worker-Done → Wait), and it protects only the accesses those specific edges connect. It does *not* magically make all access safe. Reasoning correctly means identifying exactly which edges a mechanism establishes and checking that they connect the specific conflicting accesses you care about. The WaitGroup version here is safe only because the workers write disjoint locations *and* the WaitGroup publishes to the reader; change either condition and the analysis changes.

There is a symmetric edge the WaitGroup establishes that is worth naming for completeness: `wg.Add` and the launching of the workers. In correct usage, `wg.Add(1)` is called *before* the `go` statement that starts the worker (as in the example), which ensures the counter is incremented before the goroutine could possibly call `Done`. Calling `Add` *inside* the goroutine is a classic bug: the `Wait` in the main goroutine might observe the counter at zero (before the goroutine ran its `Add`) and return prematurely, defeating the whole synchronization. So the WaitGroup actually depends on *two* orderings — `Add` before the goroutine starts (which the program-order-then-`go` edge provides when `Add` precedes `go`), and `Done` before `Wait` returns (the publication edge) — and getting the first one wrong silently breaks the second. This is a good illustration of the general principle that a synchronization primitive's guarantee holds only when you use it according to its contract; the WaitGroup publishes correctly *only if* you established the count before the concurrency began. Reasoning about *which* edges a primitive establishes must include reasoning about the usage preconditions that make those edges hold.

### 5.10 Reasoning about happens-before (a pseudocode analysis)

Rather than code, this final example is a reasoning template: how to verify a shared access is safe by checking for a happens-before edge. This is the mental procedure the race detector automates and that you apply when reasoning about correctness.

```
HAPPENS-BEFORE ANALYSIS for a shared variable access:

  For each pair of accesses (A, B) to the same variable where at least one writes:
    Is there a happens-before edge A → B or B → A?
      Edge sources:
        - same goroutine, program order?           → ordered (safe)
        - connected by a channel send/receive?      → ordered (safe)
        - connected by mutex unlock/lock (same mu)? → ordered (safe)
        - connected by sync.Once / WaitGroup / go?  → ordered (safe)
        - connected by atomic store/load?           → ordered (safe)
      If NO edge connects them → they are CONCURRENT → DATA RACE (bug)

  To FIX a data race: introduce an edge between the conflicting accesses,
    e.g., protect both with the same mutex, or transfer via a channel,
    or make the variable atomic.

  Remember: an edge gives VISIBILITY of everything before it, transitively.
    If write W → release R, and acquire Q reads what R published, and Q → read X,
    then W → X: X sees W's write (and everything before W).
```

This analysis template is the operational essence of the chapter: for every pair of conflicting accesses, ask whether a happens-before edge connects them; if not, it is a data race, fixed by introducing an edge. This is exactly what the race detector does automatically (tracking the happens-before relation and flagging unconnected conflicting accesses), and it is what you do by hand when reasoning about a design's correctness.

It is worth practicing this template until it becomes automatic, because it is the single most useful skill the memory model provides. When you see any shared variable in concurrent code, your reflex should be to ask: "Who writes this? Who reads it? Is every write-read and write-write pair connected by a happens-before edge?" If yes, the variable is safe; if any pair is unconnected, it is a data race. This reflex transforms the vague worry "is this concurrent code safe?" into a concrete, answerable checklist. And crucially, the *fix* falls out of the analysis: to make an unconnected pair safe, introduce an edge between them — protect both with the same mutex, transfer via a channel, or make the variable atomic. The template is thus both a *diagnostic* (find the missing edge) and a *prescription* (add the edge), which is why internalizing it is the practical payoff of understanding the memory model. It is also, as noted, exactly the reasoning you will lift into the distributed setting via logical clocks, where "is there a happens-before edge?" becomes "do the vector clocks show a causal dependency?" The transitivity note is important: happens-before chains through synchronization, so a write before a release is visible after any acquire that (transitively) reads what the release published. Internalizing this template — "for shared access, find the happens-before edge, or it's a race" — is the practical skill the memory model gives you, and it is precisely the reasoning you will later apply, via logical clocks, to establish causal ordering in distributed systems.

---

## 6. Mental models / diagrams

Diagrams make the abstract memory-model concepts concrete. The five below cover the store-buffer/cache picture, the happens-before graph, the reordering timeline, the acquire/release barrier, and the memory-model-to-distributed-consistency correspondence. Sketching these when reasoning about visibility is a high-leverage habit. Because the memory model is the most abstract topic in the phase, these diagrams are especially valuable: the store-buffer picture makes visceral *why* visibility is not automatic, the happens-before graph makes *which* operations are ordered checkable at a glance, and the correspondence diagram makes the bridge to distributed systems concrete. When a visibility question feels slippery, drawing the happens-before graph — nodes for operations, edges for synchronization — and asking "is there a path from this write to that read?" turns the abstract question into a concrete graph reachability check, which is exactly what the race detector computes.

### 6.1 Why writes are not instantly visible (store buffers and caches)

This diagram shows why a write by one core is not instantly visible to another — the physical reality the memory model must specify.

```
   Core A                          Core B
  ┌────────────┐                  ┌────────────┐
  │ registers  │                  │ registers  │
  │ store buf  │ x=1 (queued!)    │ store buf  │
  │ L1 cache   │ x=0 (stale)      │ L1 cache   │ x=0 (stale)
  └─────┬──────┘                  └─────┬──────┘
        │                                │
        └────────── L2 / L3 / RAM ───────┘
                    x = 0 (not yet updated)

   Core A does `x = 1`: it goes into A's STORE BUFFER first,
   not immediately to cache/RAM. Core B reading `x` sees 0
   (its stale cache) until the write propagates — which may be
   delayed, and reordered relative to A's other writes.

   A memory barrier / synchronization FLUSHES the store buffer
   and forces cache coherence, making the write visible.
```

The diagram makes visceral why the naive "shared array, instant visibility" model is false: a write sits in a store buffer, propagates through cache levels with delay, and other cores read their own (possibly stale) cached copies. This is the physical reason visibility is not automatic and why a happens-before edge (which, at the hardware level, involves a barrier that flushes buffers and forces coherence) is required to guarantee a write is seen. Every visibility failure in this chapter traces to this picture: without synchronization, the write may be stuck in a buffer or the read may hit a stale cache line.

It is worth appreciating that the store buffer and per-core caches are not defects but *essential performance optimizations* — without them, every write would have to travel all the way to shared memory and be acknowledged before the core could continue, which would make modern CPUs orders of magnitude slower. The store buffer lets a core fire off a write and immediately continue with the next instruction; the caches let a core read frequently-used data at nanosecond speed instead of fetching from far-slower main memory. These optimizations are *why* CPUs are fast, and the relaxed memory model exists precisely to *permit* them. So the "problem" of delayed visibility is really the price of performance, and the memory model is the contract that lets you have the performance (buffers, caches, reordering) while still being able to write correct concurrent code (by establishing happens-before edges where you need visibility). Understanding that the complications are performance features, not bugs, reframes the memory model from an annoyance into a sensible bargain: the hardware goes fast, and you insert synchronization exactly where you need ordering, paying the barrier cost only there.

### 6.2 The happens-before graph

This diagram shows a happens-before graph: nodes are operations, edges are happens-before relations (program order + synchronization), and the partial order determines visibility.

```
  Goroutine 1                         Goroutine 2
  ───────────                         ───────────
   W(data=42)                          .
      │ program order                  .
      ▼                                .
   ch <- x  ─────── send→recv ──────▶  <-ch
      │              (sync edge)         │ program order
      ▼                                  ▼
   (more G1 ops)                       R(data)  ← sees data==42 (via the chain)

  Happens-before chain: W(data) → ch<-x → <-ch → R(data)
  Therefore W(data) → R(data): the read is GUARANTEED to see 42.

  If there were NO channel edge (plain variable, no sync):
    W(data) and R(data) would be CONCURRENT (no path between them)
    → DATA RACE → R(data) may see 0, 42, or garbage.
```

The graph makes the core mechanism visible: a happens-before edge (the channel send→receive) *connects* the write to the read through a chain, and because happens-before is transitive, the write is guaranteed visible to the read. Remove the synchronization edge and the two operations become *unconnected* in the graph — concurrent — which is precisely a data race with no visibility guarantee. This is the exact structure the reasoning template of §5.10 checks, and it is the structure the race detector tracks. "Is there a path in the happens-before graph from the write to the read?" is the question that determines safety.

This graph view also clarifies why happens-before is a *partial* order rather than a total one. In a total order, every pair of operations would be ordered (one before the other); in this partial order, only pairs connected by a path are ordered, and many pairs — operations in different goroutines not connected by synchronization — are simply *incomparable* (concurrent). The graph makes this concrete: two nodes with no path between them (in either direction) are concurrent, and for such pairs the memory model provides no ordering or visibility guarantee. Data races live exactly among these unconnected pairs. This is why the whole practice of eliminating data races is the practice of *adding edges* to the graph until every pair of conflicting accesses is connected by a path — at which point the program is data-race-free and, by SC-DRF, behaves sequentially consistently. The happens-before graph is thus not just an illustration but the precise object you are manipulating (adding synchronization edges to) when you make concurrent code correct.

Drawing the graph also makes an efficiency insight visible: you do not need an edge between *every* pair of operations, only enough edges that every *conflicting* pair is connected by *some* path. Because happens-before is transitive, a single well-placed edge can order many pairs at once (everything upstream of it becomes ordered before everything downstream). This is why a small number of synchronization points can make a large program correct — one channel handoff or one lock can transitively order dozens of accesses on either side of it. The graph view turns "where do I need synchronization?" into a covering problem: place the minimum edges such that the transitive closure connects all conflicting pairs. Experienced concurrent programmers develop an eye for this, placing few, well-chosen edges (often at natural handoff points like producer-to-consumer boundaries) rather than scattering locks everywhere, because they are implicitly reasoning about the transitive closure of the happens-before graph rather than about individual accesses.

### 6.3 Reordering timeline

This timeline shows how program order, execution order, and observed order can all differ — the source of reordering surprises.

```
  Program order (what you wrote):     W(a=1) ; W(b=2)
  Execution order (CPU, reordered):   W(b=2) ; W(a=1)   ← allowed! (independent)
  Observed by another thread:         sees b==2, then a==0 briefly

  Timeline as another thread sees it:
    t0: a=0, b=0
    t1: a=0, b=2   ← "impossible" under SC, but allowed under relaxed!
    t2: a=1, b=2

  A release barrier between the writes would FORBID the reorder:
    W(a=1) ; [release barrier] ; W(b=2)
    → other threads that see b==2 are GUARANTEED to see a==1.
```

This timeline captures the reordering surprise: the two writes, independent in a single-threaded view, can execute and become visible in the opposite of program order, so another thread observes the "impossible" state `b==2, a==0`. This is not a bug in the hardware; it is the defined behavior of relaxed memory models, and it is *only* prevented by a barrier (which a release operation or a lock provides) between the writes. The diagram shows why "write data, then set flag" is unsafe without synchronization on the flag: the flag-write can be observed before the data-write. It is the visual form of §5.4's lesson.

The diagram's final block — showing that a release barrier between the writes forbids the reorder — is the constructive counterpart to the problem, and it is worth reading as the general recipe. Whenever you have a producer that writes several things and a consumer that must see them consistently, the fix is always the same shape: place a release on the *last* write the producer does (the one that signals readiness) and an acquire on the *first* read the consumer does (the one that checks readiness), so the release-acquire pair orders everything the producer did before it against everything the consumer does after it. The diagram shows this with a single barrier between two writes, but the principle scales: no matter how many writes precede the release, all of them are ordered before it, and no matter how many reads follow the acquire, all of them see the published state. This is why "put the data behind a released flag and check the flag with an acquire" is the universal publication recipe — the diagram is the two-variable instance of a pattern that works for arbitrarily complex published state, because the release/acquire pair orders whole *sets* of operations, not just the two adjacent to the barrier.

The three distinct "orders" in the diagram — program order, execution order, and observed order — are worth separating carefully because conflating them is the root of much confusion. *Program order* is what you wrote in the source. *Execution order* is the order the CPU actually performs the operations, which may differ (out-of-order execution). *Observed order* is the order in which *another thread* perceives the operations becoming visible, which may differ from both (due to store buffers and cache-coherence timing). Naive intuition assumes all three are identical; the memory model says they can all differ for unsynchronized operations, and that only happens-before edges force them to agree where you need them to. When reasoning about what another thread can see, you must reason about *observed* order — which, absent synchronization, is not constrained to match program order. This three-way distinction (write, execute, observe) is a precise way to think about why reordering surprises happen and why barriers are needed to constrain the observed order.

A subtle corollary of the observed-order concept is that *different observing threads can perceive different orders* — there is not even a single "observed order" shared by all observers under a relaxed model. Thread B might see `a` before `b` while thread C sees `b` before `a`, because each observes writes propagating to *its* cache with its own timing. This is why the diagram says "as another thread sees it" (singular thread) rather than "as observed globally": globally, there may be no consistent order at all. Sequential consistency's defining property is precisely that it *forbids* this — under SC every observer agrees on one order — which is exactly the expensive guarantee relaxed hardware drops. Understanding that "observed order" is per-observer, not global, is the deepest form of the reordering insight and the one that most decisively breaks the shared-array intuition: not only can what you observe differ from what you wrote, but what *you* observe can differ from what your *colleague thread* observes of the very same writes.

### 6.4 Acquire/release as one-way barriers

This diagram shows acquire and release as asymmetric one-way barriers that bracket a critical section, publishing and subscribing to writes.

```
   Release (Unlock / store-release):        Acquire (Lock / load-acquire):
   ┌─────────────────────────┐             ┌─────────────────────────┐
   │  op1                     │             │  ▲ acquire ══════════════│  no op below
   │  op2   (all these MUST   │             │  │ (nothing below can    │  moves above
   │  op3    complete &       │             │  │  move above it)       │
   │  ══════ become visible   │             │  op1                     │
   │  ▼ release  BEFORE this) │             │  op2  (subscribe: see    │
   │  (nothing above moves    │             │  op3   published writes) │
   │   below the release)     │             │                         │
   └─────────────────────────┘             └─────────────────────────┘

   Paired:  [G1: ...writes...; RELEASE flag]  →  [G2: ACQUIRE flag; read...writes]
   Everything before G1's release is visible after G2's acquire.
```

The diagram shows the asymmetry that makes acquire/release work: a release is a barrier that prior operations cannot cross forward (so they complete and publish before the release), and an acquire is a barrier that subsequent operations cannot cross backward (so they see the published writes). Bracketing a critical section with acquire (entry) and release (exit) correctly contains and publishes its effects. When a release by one unit is matched by an acquire by another (reading what the release published), the happens-before edge is established: everything before the release is visible after the acquire. This is the precise mechanism of "unlock publishes, lock subscribes."

The one-way nature of each barrier is worth dwelling on because it is more permissive — and thus faster — than a full barrier that blocks all reordering in both directions. A release only prevents prior operations from moving *after* it; operations *after* a release may still move before it (they are not yet published, so it does not matter). An acquire only prevents subsequent operations from moving *before* it; operations before an acquire may still move after it. This asymmetry is exactly what a critical section needs and nothing more: the acquire keeps the critical section's operations from leaking out the front, the release keeps them from leaking out the back, and operations *outside* the critical section can be freely reordered into the gaps where it does not matter. Because one-way barriers permit more reordering than full barriers, acquire/release is cheaper than sequential consistency (which effectively uses full barriers), which is why high-performance lock-free code uses acquire/release where it suffices. The diagram's asymmetric arrows are the visual key to understanding why acquire/release is both *sufficient* for critical sections and *cheaper* than full sequential consistency.

There is a pleasing symmetry in the diagram worth naming: the acquire and release barriers are *mirror images* pointing in opposite directions, and it is precisely their opposition that closes the critical section. The acquire's barrier faces backward (nothing after it may cross to before), the release's faces forward (nothing before it may cross to after), and between them the critical section is sealed from both ends — like two one-way valves oriented to trap a fluid between them. Neither valve alone traps anything; a lone acquire lets operations leak out the back, a lone release lets them leak out the front. Only the *pair*, oriented oppositely, contains the section. This is the geometric intuition behind why locking requires *both* a lock and an unlock, and why an atomic used for publication requires *both* a release-store and an acquire-load: each is one valve, and containment (or, for publication, a complete happens-before edge) needs the pair oriented against each other. The mirror-image structure is not incidental decoration in the diagram; it is the reason the mechanism works.

### 6.5 Memory model ↔ distributed consistency correspondence

This diagram shows the structural correspondence between the shared-memory happens-before and the distributed happens-before (Lamport) — the bridge to the rest of the curriculum.

```
   SHARED MEMORY (this chapter)          DISTRIBUTED (later chapters)
   ────────────────────────────         ────────────────────────────
   cores                                 nodes
   shared memory                         no shared memory (network)
   program order (within goroutine)  ≈   program order (within node)
   channel send → receive            ≈   message send → receive
   mutex/atomic establishes edge     ≈   logical clock captures edge
   happens-before (partial order)    =   happens-before (SAME relation!)
   sequential consistency            ≈   linearizability / sequential
   relaxed memory                    ≈   eventual consistency
   data race = no HB edge            ≈   concurrent updates = conflict

   The happens-before relation is IDENTICAL; only the substrate differs.
   Lamport defined it for DISTRIBUTED systems FIRST (1978), then it was
   applied to shared-memory models.
```

This correspondence diagram is the chapter's most important forward-looking idea: the happens-before relation you have learned for shared memory is *the same relation* that governs distributed systems, with message send/receive playing the role of channel send/receive, and logical clocks playing the role of synchronization primitives (reconstructing the edges that shared memory establishes cheaply). Sequential consistency, causal ordering, and eventual consistency are the distributed analogs of the memory models. Recognizing this identity — not analogy, identity — is why mastering happens-before here is direct preparation for distributed consistency, and it is the reason this chapter is the theoretical capstone of the foundations phase and the springboard into the distributed material.

The one row of the diagram that most repays reflection is "no shared memory (network)." In the shared-memory setting, a happens-before edge can be established *cheaply and reliably* by a synchronization primitive — a lock acquire, a channel send — because the cores genuinely share memory and the hardware's cache-coherence machinery does the propagation. In the distributed setting, there is *no* shared memory to propagate through, so the happens-before edge must be *reconstructed* from the messages nodes exchange, using logical clocks that piggyback ordering information on those messages. And the messages themselves are unreliable (they can be lost, delayed, duplicated, reordered), so even reconstructing the relation is harder. This is the essential difference between the two settings and the source of distributed systems' extra difficulty: the *relation* is the same, but *establishing and reconstructing* it goes from cheap-and-reliable (shared memory) to expensive-and-unreliable (network). Everything the distributed-systems curriculum adds — logical and vector clocks, causal broadcast, consensus — is machinery for reconstructing and enforcing the happens-before relation despite the network's unreliability. So this diagram is literally the map from what you know (shared-memory happens-before) to what you will learn (distributed happens-before), with the network's unreliability as the one new complication layered on top of a familiar foundation.

---

## 7. Code snippet — a complete runnable example

The following complete Go program demonstrates the difference between a broken (unsynchronized, no happens-before) and a correct (synchronized, happens-before established) version of the classic producer-consumer publication, and verifies the correct one is race-free. It ties together visibility, happens-before, and the channel/atomic mechanisms. Run with `go run -race main.go`.

```go
// Demonstrates happens-before via channels for safe publication.
// Run with:  go run -race main.go   (clean — no data races)
package main

import (
	"fmt"
	"sync"
)

// Data is produced by workers and published to consumers. The publication
// goes through a channel, whose send→receive happens-before edge guarantees
// the consumer sees the fully-produced Data (no data race, no stale reads).
type Data struct {
	values []int
	sum    int
}

func produce(id int) *Data {
	d := &Data{}
	for i := 0; i < 100; i++ {
		d.values = append(d.values, id*100+i)
		d.sum += id*100 + i
	}
	return d // fully constructed before we send it
}

func main() {
	const numProducers = 4
	results := make(chan *Data, numProducers) // channel carries happens-before

	var wg sync.WaitGroup
	for id := 0; id < numProducers; id++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			d := produce(id)  // construct data
			results <- d      // SEND: happens-before the receive; publishes *d
		}(id)
	}

	// Closer: once all producers are done, close so the range terminates.
	go func() {
		wg.Wait()
		close(results)
	}()

	// Consumer: each RECEIVE happens-after the corresponding SEND, so the
	// received *Data is fully visible — no synchronization of its fields needed.
	total := 0
	count := 0
	for d := range results {
		total += d.sum        // safe: d is fully published via the channel edge
		count += len(d.values)
	}
	fmt.Printf("consumed %d producers, %d values, total sum %d\n", numProducers, count, total)
}
```

This program is worth studying as the positive counterpart to the broken examples: it shows what *correct* cross-goroutine data sharing looks like, and why it is correct. Every cross-goroutine access is ordered by a happens-before edge (the channel sends/receives and the WaitGroup), so the program is data-race-free and, by SC-DRF, behaves as if sequentially consistent — you can reason about it with simple interleaving intuition. It is also idiomatic Go, demonstrating that the memory-model-correct way and the idiomatic way coincide when you use channels for data transfer. This is the reference pattern to internalize: transfer data between goroutines via channels, and the channel's happens-before edge makes the transfer visible and safe automatically.

Observe also the small but important detail of the separate closer goroutine that calls `wg.Wait()` then `close(results)`. This structure is necessary because the consumer ranges over the channel until it is closed, but the channel must not be closed until all producers have sent — and only the producers know when they are done, tracked by the WaitGroup. Putting the `Wait`-then-`close` in its own goroutine lets the main goroutine start consuming immediately (ranging over `results`) while the closer waits in the background for producers to finish, avoiding a deadlock that would occur if `main` tried to both wait for producers and drain the channel that the producers are still filling. This "fan-in with a dedicated closer" is a standard Go pattern, and its correctness rests on layered happens-before edges: the producers' `Done` calls happen-before the closer's `Wait` returns, which happens-before the `close`, which happens-before the consumer's range terminates — a chain that guarantees the consumer processes exactly all produced values and then stops. Noticing how the pattern composes multiple edges (WaitGroup and channel close) into a correct whole is a good exercise in the transitive, compositional reasoning the chapter teaches.

This program is the memory model in action. Each producer constructs a `Data` structure entirely, then sends a pointer to it on the `results` channel. The channel's send→receive happens-before edge guarantees that when the consumer receives the pointer, the *entire* `Data` structure it points to — every field, every slice element written before the send — is visible to the consumer. This is why no explicit synchronization of `Data`'s fields is needed: the channel operation *carries* the happens-before edge for the whole structure. Contrast this with sharing `*Data` through a plain variable with no channel: that would be a data race, and the consumer might see a partially-constructed `Data`. This is "share memory by communicating" as a *memory-model strategy* — the channel bundles data transfer with the visibility guarantee — and it is why idiomatic Go channel code is correct by construction. Run under `-race`, it is clean, because every cross-goroutine access is ordered by a happens-before edge (the channel sends/receives and the WaitGroup).

There is a subtle ownership discipline embedded here worth naming, because it is what makes the pattern safe beyond just the happens-before edge. Each producer *constructs* its `Data` and then *transfers ownership* of it to the consumer via the channel — after the send, the producer never touches that `Data` again. This "produce, transfer, never touch again" discipline means that at any moment, exactly one goroutine owns each `Data`: the producer while building it, the consumer after receiving it. Because ownership is exclusive and transferred atomically by the channel operation (which carries the happens-before edge), there is never a moment when two goroutines could concurrently access the same `Data` — the data race is impossible not just because of the edge but because of the *ownership transfer*. This combination — a happens-before edge plus exclusive ownership transfer — is the essence of why message-passing designs are safe, and it is the memory-model foundation of the actor model and of Go's channel philosophy. The channel does not merely publish the data; it *hands off ownership*, which is a stronger and cleaner safety property than shared-with-locking.

The ownership-transfer discipline connects directly to the distributed-systems patterns you will study later, which is why it is worth naming precisely here. In a distributed system, you cannot share memory at all, so *everything* is message passing with ownership transfer — a node sends data in a message and no longer has any way to mutate the copy the receiver now holds. Go's channel-based ownership transfer is thus a *local model* of the distributed reality: exclusive ownership handed off through a message, with no shared mutable state. This is not a coincidence but a deliberate design lineage — the actor model and CSP (Communicating Sequential Processes), which inspired Go's channels, were formulated with distribution in mind precisely because message passing with ownership transfer scales from cores to nodes without changing the programming model. When you design a Go program around channels and ownership transfer, you are, in effect, writing code whose concurrency structure would survive being distributed across machines, because you have already eliminated the shared mutable state that does not exist across machines anyway. This forward-compatibility is one of the deeper reasons "share memory by communicating" is good advice: it prepares your mental model for the distributed setting where communicating is the *only* option.

---

## 7b. Worked example (numerical / trace, step by step)

To make the memory model concrete, let us trace two scenarios at the operation level: first, how a missing happens-before edge lets a reader observe an out-of-order (reordered) state; second, how a happens-before edge (via a channel) guarantees visibility. Tracing these converts the abstract happens-before relation into a mechanical understanding of what each thread can observe.

**Trace 1: reordering with no happens-before edge.** Producer writes `data = 42` then `ready = true` (both *plain* variables, no synchronization). Consumer spins on `ready` then reads `data`. We trace an execution the relaxed memory model *permits*, where the writes become visible to the consumer out of order:

```
 Step  Producer (core A)         Consumer (core B)        A's view    B's view
 ────  ────────────────────────  ───────────────────────  ─────────   ─────────
  s0                                                        d=0 r=0     d=0 r=0
  s1   W(data=42) → store buffer                            d=42 r=0    d=0 r=0
       (not yet visible to B)                               (buffered)
  s2   W(ready=true) → store buf                            d=42 r=1    d=0 r=0
  s3   (ready propagates to B                               d=42 r=1    d=0 r=1
        BEFORE data does — reorder!)                                    ← sees ready!
  s4                            read ready → true (exit)    d=42 r=1    d=0 r=1
  s5                            read data → 0  ← STALE!     d=42 r=1    d=0 r=1
 ────  ────────────────────────  ───────────────────────  ─────────   ─────────
       Consumer saw ready==true but data==0: the "impossible" state.
       Root cause: NO happens-before edge → writes visible out of order.
```

Trace the fatal steps. The producer writes `data=42` (s1) and `ready=true` (s2), both into its store buffer. Crucially, because there is no happens-before edge (no synchronization), the memory model permits these writes to *propagate to core B in either order* — and at s3, `ready` propagates to B *before* `data` does. So at s4 the consumer reads `ready == true` and exits the loop, but at s5 it reads `data == 0` (the stale value, since `data`'s write has not yet reached B). The consumer has observed the "impossible" state `ready==true, data==0` — the reordering surprise. This is not a hardware bug; it is defined behavior for unsynchronized (racy) code under a relaxed memory model, and it is exactly why "write data, then set a plain flag" is broken. The root cause is the missing happens-before edge between the producer's writes and the consumer's reads.

It is worth pausing on the column labeled "B's view" in the trace, because it is the concrete embodiment of the per-observer visibility idea from §6.3. Notice that at step s3, A's view has both `d=42` and `r=1` (A made both writes and sees them in its own store buffer), while B's view has `d=0, r=1` — the two cores genuinely disagree about the state of memory at the same logical moment. This divergence is not a modeling artifact; it is the physical reality of independent store buffers and caches, and the trace's two separate view-columns exist precisely to make it visible. The consumer's bug arises entirely from acting on *its* view (which shows `r=1` but stale `d`) as if it were the global truth. The trace teaches that "the state of memory" is not a single well-defined thing across cores under a relaxed model — each core has its own view, and they reconcile only through the cache-coherence propagation that a happens-before edge forces to complete. Reading the two view-columns as genuinely independent perspectives, rather than as two windows onto one shared truth, is the mental shift the trace is designed to induce.

**Trace 2: the same scenario with a happens-before edge (channel).** Now the producer sends `data` on a channel and the consumer receives it. The send→receive edge forces the ordering:

```
 Step  Producer (core A)              Consumer (core B)         Result
 ────  ─────────────────────────────  ────────────────────────  ────────────────
  s0                                                              d not yet sent
  s1   W(data=42)                                                 (local to A)
  s2   ch <- data                     (blocked, waiting to recv)
       ── SEND: this is a RELEASE ──▶
       (flushes A's writes, establishes
        happens-before with the recv)
  s3                                  v := <-ch  ── ACQUIRE ──    receives 42
                                      (sees everything A did
                                       before the send)
  s4                                  read v → 42  ← CORRECT!     data is visible
 ────  ─────────────────────────────  ────────────────────────  ────────────────
       Happens-before chain: W(data=42) → ch<-data → <-ch → read v
       Therefore W(data) → read: the read is GUARANTEED to see 42.
```

The difference is decisive. The channel send at s2 acts as a release (it flushes the producer's prior writes and establishes a happens-before edge with the receive); the channel receive at s3 acts as an acquire (it subscribes to everything the sender did before the send). So the happens-before chain `W(data=42) → send → receive → read` guarantees the consumer's read sees `42` — the stale-read of Trace 1 is impossible. This trace shows *mechanically* how a happens-before edge (here, the channel send/receive) converts the unpredictable relaxed-memory behavior of Trace 1 into a guaranteed, ordered, visible result. It is the concrete meaning of "the channel carries the happens-before edge," and reproducing it from memory is a good test of whether you understand how synchronization establishes visibility.

**Trace 3: transitivity of happens-before.** Finally, a short trace showing how happens-before chains transitively through synchronization, which is what makes complex programs analyzable:

```
 Goroutine 1:  W(x=1) ─┐ program order
                       ▼
               ch1 <- a ─── send→recv ──▶ Goroutine 2: <-ch1
                                                         │ program order
                                                         ▼
                                                    ch2 <- b ── send→recv ──▶ G3: <-ch2
                                                                                    │
                                                                                    ▼
                                                                              R(x) reads x

  Chain: W(x) → ch1<-a → <-ch1 → ch2<-b → <-ch2 → R(x)
  By transitivity: W(x) → R(x)
  → Goroutine 3's read of x is GUARANTEED to see 1,
    even though G1 and G3 never communicated DIRECTLY.
```

This transitivity trace shows the power of happens-before: even though goroutine 1 and goroutine 3 never communicate *directly*, the happens-before relation chains through goroutine 2 (G1 → G2 via ch1, G2 → G3 via ch2), so by transitivity G1's write is visible to G3's read. This is why happens-before is defined as a *transitive* relation, and it is what lets you reason about visibility across long chains of synchronization in complex programs: you follow the edges transitively from write to read, and if a path exists, the write is visible. This same transitive-chaining is exactly how *causality* propagates through a distributed system via message chains, which is why logical clocks (which track happens-before) capture transitive causal dependencies. The transitivity of happens-before is the property that makes both shared-memory and distributed reasoning tractable.

It is worth drawing out the contrast between what Trace 3 *guarantees* and what it does *not*, because the boundary is instructive. The trace guarantees that G3's read of `x` sees G1's write, because there is a *path* of happens-before edges from the write to the read. But suppose G3 also reads some variable `y` that G1 wrote *after* sending on `ch1` — then whether G3 sees that write depends on whether it too lies on the transitive path, which it may not. Transitivity gives you visibility of everything ordered *before* the earliest edge in the chain, propagated along the chain; it gives you nothing about writes that happen *off* the chain or *after* the point where the chain branched away. So the discipline is to trace the *specific* path from the *specific* write to the *specific* read and confirm every write you care about lies before an edge on that path. Transitivity is powerful — it lets visibility flow across intermediaries that never directly communicated — but it is not omnipotent: it flows only along the edges that actually exist, and a write that is not upstream of some edge on the path is simply not carried. Precise reasoning means following the path, not assuming that "there is a chain somewhere, so everything is visible."

---

## 7c. Real-world case studies

These case studies show memory-model issues in real systems and the lessons they taught the industry. They span the arc from a costly historical mistake (Java's broken double-checked locking) through the modern hardware-diversity challenge (x86-only bugs exposed by ARM) to the foundational origin of the happens-before relation itself (Lamport's distributed-systems paper). Read together, they make the case that the memory model is not academic abstraction but hard-won, practically-essential knowledge: the DCL debacle shows what happens without a correct memory model, the ARM case shows why you must program against the language model rather than incidental hardware, and the Lamport origin shows that this chapter's central concept is the same one that underpins all of distributed systems.

### 7c.1 The double-checked locking debacle (Java, pre-2004)

The most famous memory-model case study is double-checked locking (DCL) in Java. Before the JSR-133 memory-model revision (Java 5, 2004), the DCL idiom for lazy singleton initialization was published in respected books and widely used — and it was *broken*. The idiom checks the singleton reference without a lock (fast path), and only if null acquires a lock, re-checks, and initializes. The bug: the write that publishes the reference (making it non-null) could be reordered *before* the writes that construct the object's fields, so another thread on the fast path could see the reference as non-null while the object was not yet fully constructed, and use a partially-initialized object. This affected real production code and was subtle enough to fool experts. The JSR-133 fix made DCL correct *if* the singleton field is declared `volatile` (which inserts the barriers preventing the harmful reordering). The lesson, which propagated to every subsequent language, is that publication (making an object visible to other threads) requires proper memory ordering, and naive lazy-initialization idioms are memory-model traps. It is why Go provides `sync.Once` and Java the initialization-on-demand holder idiom — language-provided primitives that encapsulate correct publication — rather than leaving programmers to hand-roll DCL.

### 7c.2 x86-only bugs exposed by ARM's weaker model

As ARM processors proliferated — in phones, then Apple Silicon Macs, then AWS Graviton and other ARM servers — a class of latent concurrency bugs that had lurked undetected on x86 began to surface. The reason is memory-model strength: x86 provides Total Store Order (relatively strong, few reorderings), which *accidentally* makes some incorrectly-synchronized code work; ARM provides a much weaker model (extensive reordering), which *exposes* the missing happens-before edges. Code that relied on ordering the language memory model never guaranteed — but that x86's strong hardware happened to provide — would pass all tests on x86 developer machines and CI, then fail mysteriously in production on ARM. This has been a real and growing source of bugs as the industry diversified beyond x86. The lesson is to rely on the *language memory model's* guarantees (which account for the weakest target hardware), not on the incidental behavior of x86, and to test concurrent code on ARM (or under tools that simulate weak ordering) to expose these bugs before production. It is a concrete demonstration of §2.4 and §3.4: memory-model bugs that one hardware masked are exposed by another.

A practical mitigation this case study points to is the use of tools that *simulate* weak ordering even when you only have strong hardware, so you do not have to wait for an ARM production incident to find the bug. Thread sanitizers and race detectors flag the missing happens-before edge regardless of hardware — they detect the *pattern* (unordered conflicting accesses), not the *manifestation* — which is why running `-race` on x86 catches the very bugs that would otherwise only appear on ARM. Beyond that, some research and testing tools deliberately inject reorderings or run under a relaxed-memory model simulator to *provoke* the outcomes that strong hardware hides. The strategic takeaway is that you should not rely on *observing* the failure (which requires the right hardware and timing) but on *detecting the pattern* (which the race detector does everywhere) and *reasoning about the edges* (which requires no hardware at all). The ARM-exposes-x86-bugs phenomenon is real and growing, but the defense is not "buy ARM hardware to test on" so much as "use pattern-detecting tools and edge-based reasoning that catch the bug on any hardware" — with ARM testing as a valuable additional net rather than the primary one.

### 7c.3 The Go memory model and channel-based correctness

Go's design deliberately makes the channel the primary happens-before-establishing mechanism, and this design choice — grounded in the memory model — is a case study in making a language's concurrency correct by default. Because the Go memory model guarantees send→receive happens-before, idiomatic channel-based code (produce data, send it; receive it, use it) is correct by construction: the channel carries the visibility guarantee for the transferred data, so programmers rarely need to reason explicitly about memory ordering. This is a significant ergonomic and correctness win over shared-memory-with-locks designs, where programmers must manually ensure every access is properly locked. Go's success in making concurrent network services approachable owes much to this: the memory model plus channels means "share memory by communicating" produces correct code without the programmer having to be a memory-model expert. The lesson for language design is that aligning the concurrency idiom (channels) with the memory model's guarantees (send→receive edges) lets ordinary programmers write correct concurrent code — the memory model working *for* the programmer rather than being a trap.

The contrast with the shared-memory-plus-locks style prevalent in older languages sharpens the point. In a lock-based design, the memory model's guarantees (unlock→lock visibility) are real but *invisible in the code* — you see a `Lock`/`Unlock` around a critical section, but nothing in the syntax reminds you that *every* access to the protected data must go through *that* lock, and the compiler does not enforce it. The correctness invariant lives outside the code, in convention and documentation, which is why lock-based code so often accumulates the "one forgotten unsynchronized access" bug. Channel-based transfer, by contrast, makes the invariant *structural*: the data physically moves through the channel, so there is no way to accidentally access it on both sides simultaneously — the ownership transfer is the synchronization. Go did not eliminate shared-memory-with-locks (it provides `sync.Mutex`), but by making channels the idiomatic default it steered ordinary programmers toward the style where correctness is structural rather than conventional. This is the practical genius of aligning idiom with memory model: it is not that channels are the *only* correct tool, but that they make the *easy, natural* way to write the code also the *correct* way, which is the highest goal of language design for concurrency.

### 7c.4 Sequential consistency in distributed databases (Spanner, and the cost)

Lamport's sequential consistency and its stronger cousin linearizability are not just memory-model concepts — they are the strongest *distributed* consistency models, and the case of Google Spanner illustrates both their value and their cost. Spanner provides external consistency (linearizability) across a globally-distributed database, which is extraordinarily useful (applications can reason as if there were a single global order of transactions) but extraordinarily expensive to provide across continents — Spanner uses synchronized atomic clocks (TrueTime) and deliberate waits to achieve it. This is the distributed analog of the memory-model trade-off: strong consistency (SC/linearizability) is intuitive and easy to program against but costly to provide; weaker consistency (causal, eventual) is cheaper but requires the programmer to handle relaxed guarantees. The happens-before relation of this chapter is exactly what causal consistency preserves in the distributed setting. Spanner's engineering — spending real resources (atomic clocks, latency) to provide strong consistency — is the distributed version of a CPU spending barriers to provide sequential consistency, and it shows that the memory-model concepts of this chapter recur, with the same trade-offs, at the largest scales of distributed systems.

### 7c.5 The C++11 memory model and portable concurrency

Before C++11, the C++ language had *no* memory model at all — the standard did not even acknowledge threads, so multithreaded C++ relied on platform-specific extensions and compiler-specific behavior, making portable concurrent code nearly impossible to write correctly. Different compilers and platforms made different (undocumented) assumptions, and code correct on one could be broken on another. C++11 introduced a formal memory model (developed by Hans Boehm, Sarita Adve, and others) with `std::atomic` and the full spectrum of memory orderings (`relaxed`, `acquire`, `release`, `acq_rel`, `seq_cst`), finally giving C++ programmers a well-defined, portable contract for concurrent memory access. This was a watershed: it made it *possible* to write portable, correct, high-performance concurrent C++, and it directly influenced Rust's memory model. The case study's lesson is twofold: first, a memory model is *necessary* for portable concurrency (without one, "correct" is undefined and platform-dependent); second, exposing the full ordering spectrum gives experts maximum control at the cost of maximum danger — the `relaxed` and manual acquire/release orderings are powerful but among the easiest ways to write subtly-broken concurrent code, which is why Go and Java deliberately chose to hide the spectrum behind sequentially-consistent defaults. The C++11 model is the reference point for understanding the trade-off between control and safety in memory-model design.

One detail of the C++ model worth singling out is `memory_order_consume`, because its troubled history is a cautionary tale about memory-model design ambition. `consume` was intended to be a cheaper form of `acquire` that ordered only operations *data-dependent* on the loaded value (following the pointer you loaded), exploiting the fact that most hardware naturally preserves data-dependency ordering without a barrier — so a dependent load needs no explicit fence. In principle this would make pointer-chasing publication (the common case) essentially free even on weak hardware. In practice, `consume` proved so difficult to specify precisely and to implement correctly that compilers simply promote it to `acquire` (emitting the barrier `consume` was meant to avoid), rendering it useless, and the standards committee has repeatedly tried to redesign it. The lesson is that a memory model is not just an abstract specification but must be *implementable* and *reasonable-about* by real compilers and real programmers, and even world-class experts can design a feature (`consume`) that is theoretically elegant but practically unworkable. This reinforces why Go and Java's choice to expose *fewer* orderings is defensible: every ordering you expose is one more thing that must be correctly specified, implemented, and understood, and `consume` shows that more expressiveness can be a liability rather than an asset.

### 7c.6 Lamport's happens-before: from distributed systems to memory models

A fitting final case study is the origin of the happens-before relation itself, because it reveals that this chapter's central concept came *from* distributed systems and returned to shape shared-memory reasoning. Leslie Lamport introduced happens-before in his 1978 paper "Time, Clocks, and the Ordering of Events in a Distributed System" — one of the most cited papers in computer science — to solve a distributed problem: in a system of processes with no shared clock, how do you determine the order of events? Lamport's insight was that you do not need physical time; you need only a *partial order* capturing causality, defined by: an event is before another if they are on the same process and one precedes the other, or if one is a message send and the other its receive, closed transitively. This is *exactly* the structure of the memory-model happens-before (program order + communication edges), and it was later recognized that the same relation governs shared-memory visibility, with synchronization operations playing the role of Lamport's message send/receive. So the concept you have studied here for shared memory was born in the distributed setting, which is the deepest possible confirmation of §1.10's claim that they are the same relation. Lamport also introduced *logical clocks* in the same paper — counters that assign timestamps consistent with happens-before — which are how distributed systems *implement* the relation without shared memory. The lesson is that mastering happens-before here is not merely *analogous* to distributed reasoning; it is *literally* learning the foundational tool of distributed systems, first defined for that setting, in its simplest shared-memory form. When you reach the distributed-systems material and meet Lamport clocks, you will be meeting an old friend.

It is worth reflecting on *why* the same person, Lamport, defined both sequential consistency (1979) and happens-before (1978), because it reveals that these are not two separate contributions but two faces of a single deep idea about ordering in the absence of a global clock. Both papers grapple with the same fundamental problem: when there is no single authoritative timeline that all parties observe — whether because cores buffer and reorder, or because nodes have independent clocks and communicate only by messages — how do you define a meaningful notion of "before"? Lamport's answer in both settings is to *abandon physical time as the arbiter* and instead build order from *causality*: A is before B if A could have influenced B, captured by program order plus communication. Sequential consistency is then the strong requirement that a single such causal order exists and is respected by all; happens-before is the partial causal order itself. That one mind produced both, one year apart, at the dawn of both multiprocessor and distributed computing, is the strongest evidence that shared-memory consistency and distributed consistency are the same subject — and that this chapter and the distributed-systems chapters ahead are studying one unified theory of ordering, not two coincidentally-similar ones.

---

## 8. Common pitfalls & gotchas

The pitfalls below are the memory-model traps that most often produce subtle, hardware-dependent bugs. Each is paired with the reasoning that prevents it. The unifying theme is *assuming visibility or ordering that the memory model does not guarantee* — relying on the intuitive shared-array picture rather than the actual happens-before rules. Because these bugs are so hard to reproduce (they may pass all tests on x86 and appear only on ARM or under optimization), the pitfalls are best avoided *preventively* through discipline and reasoning rather than caught reactively through testing. Reading this list as a set of "never do this" rules — never spin on a plain flag, never hand-roll double-checked locking, never rely on x86's incidental ordering — is more effective than hoping to catch the resulting bugs after the fact, precisely because catching them after the fact is so unreliable.

- **Spinning on an unsynchronized flag.** A plain `while !done {}` may loop forever — the compiler can hoist the read, or the write may never propagate. Establish a happens-before edge: make the flag atomic, or use a channel. This is the archetypal visibility bug.

- **Assuming writes are seen in program order.** Unsynchronized writes can be observed out of order by other threads (§5.4, §7b). "Write data, then set a plain flag" is broken: the reader can see the flag before the data. The flag must be atomic (or under a lock) to order the data write before the flag.

- **Hand-rolling double-checked locking.** The naive DCL is broken (§5.7, §7c.1): the publishing write can be reordered before the constructing writes, exposing a partially-built object. Use `sync.Once` (Go) or a `volatile`/atomic reference (Java), which encapsulate correct publication.

- **Testing only on x86.** x86's strong memory model masks missing happens-before edges that ARM exposes. Code that passes on x86 can fail on ARM (phones, Apple Silicon, Graviton). Rely on the language memory model's guarantees, not x86's incidental behavior, and test on ARM.

- **Believing the GIL provides memory-model guarantees.** The Python GIL makes individual bytecodes atomic but does not provide the ordering your multi-step logic needs, and it is being removed. Do not rely on it for visibility or ordering; use explicit synchronization.

- **Using `relaxed` atomics without understanding ordering.** In C++/Rust, `relaxed` ordering provides atomicity but *no* ordering guarantees, so surrounding writes are not published. Using `relaxed` where you need `acquire`/`release` produces bugs that appear only on weak hardware. Use the default (strongest) ordering unless you are an expert with a measured need.

- **Assuming a data race is harmless if you don't care which value wins.** A data race is undefined behavior (§chapter 03), not "one value or the other" — the compiler may optimize based on the no-race assumption, producing arbitrary results (infinite loops, torn values, corruption). A data race is always a bug regardless of expected values.

- **Reading a shared variable without the edge that writes it.** Every read of a concurrently-written variable needs a happens-before edge to the write (§5.10). A read "just to check the value" is still a data race if unsynchronized, and may see stale or torn data. Route the read through the synchronization that publishes the write.

- **Forgetting that atomicity ≠ ordering.** An atomic operation gives atomicity (no torn access) *and* ordering (happens-before), but only if you use it with the right memory ordering. A `relaxed` atomic gives atomicity without ordering. For visibility of *surrounding* data, you need the ordering, not just the atomicity.

- **Assuming goroutine completion is observable without synchronization.** A goroutine finishing does *not* by itself make its writes visible to other goroutines — you need a `WaitGroup`, channel, or other edge to observe completion and publish the writes. Reading a finished goroutine's results without such an edge is a data race.

- **Confusing "works in my tests" with "correct."** Memory-model bugs are nondeterministic and hardware-dependent; passing tests (especially on x86, without `-race`) does not prove correctness. Run `-race`, stress-test, and reason about happens-before edges rather than trusting test passes.

- **Relying on `time.Sleep` for ordering.** A sleep changes timing but establishes no happens-before edge. Code that "works" because a sleep makes the buggy interleaving rare is still buggy — the sleep provides no visibility or ordering guarantee. Use real synchronization.

- **Publishing a mutable object and continuing to mutate it.** Even with a proper publication edge, if you keep mutating an object after publishing it while readers read it, you have a data race on the ongoing mutations. Safe publication guarantees readers see the object *as of publication*; for ongoing changes, either make the object immutable (publish a new version to change it) or protect all access with a lock.

- **Assuming `final`/`const` alone guarantees visibility.** In Java, `final` fields have special safe-publication semantics, but only if the object is properly constructed (no leaking `this` during construction). In Go, there is no `final`; immutability is by convention. Do not assume a "constant" is safely visible without the publication edge; immutability helps only *after* safe publication.

- **Mixing memory orderings inconsistently in lock-free code.** In C++/Rust, using `acquire` on the load but forgetting `release` on the paired store (or vice versa) breaks the happens-before edge — you need *both* halves. A common lock-free bug is establishing only one side of the acquire/release pair, which provides no ordering. The edge requires a matching release and acquire.

- **Believing a single global order exists across all operations.** Under relaxed models, there is *no* single global order that all threads agree on (except for sequentially-consistent operations). Two threads can observe two independent writes in different orders. Reasoning as if a global order always exists leads to wrong conclusions about what states are observable; only happens-before-ordered operations have a guaranteed relative order.

- **Protecting a variable with different mutexes at different access sites.** The unlock→lock happens-before edge only connects accesses guarded by the *same* mutex. If one code path locks `muA` and another locks `muB` around accesses to the same variable, no edge connects them and it is a data race despite both being "locked." The invariant is one mutex consistently guarding each piece of shared state; mixing mutexes provides exclusion against nothing.

- **Assuming a read-only operation cannot race.** A read that never writes still races with a concurrent *write* to the same location (read-write pairs conflict). "I'm only reading it" does not make an unsynchronized access safe if another goroutine may be writing; you need a happens-before edge to the write. Only when *no* thread writes (fully immutable after publication) is unsynchronized reading safe.

- **Trusting that a lock around the write alone suffices.** Both the write *and* every read of a shared variable must go through the synchronization; locking only the writes while reading without the lock leaves the reads unordered relative to the writes — a data race. The edge must connect *every* conflicting pair, which means every read as well as every write must traverse the same synchronization.

- **Reusing a published immutable object as mutable "just this once."** Once you have published data as immutable and readers rely on that, a single "small" in-place mutation reintroduces a write that races with all the lock-free readers. The immutability contract is all-or-nothing: to change immutable published data you must publish a new version, never mutate the old, even for a field you think no one is reading.

---

## 9. Best practices & when to use vs. not

Turning the chapter into a decision guide. The principles below generate correct memory-model reasoning; the specific rules follow. The overarching best practice is to *not* be a memory-model expert most of the time — instead, follow the discipline (synchronize shared access via channels/locks/atomics, run `-race`) that earns you the SC-DRF bargain, so you can reason with simple sequential-consistency intuition. Deep memory-ordering reasoning (acquire/release, relaxed atomics) is a specialist skill for the rare lock-free hot path; for the vast majority of code, "establish a happens-before edge for every cross-goroutine data communication, and prefer channels" is the entire practice. The best practices below operationalize this: they are mostly about *establishing edges correctly and simply*, not about manipulating memory ordering directly.

### 9.1 Guiding principles

- **Rely only on happens-before edges for cross-unit visibility and ordering.** For every piece of data communicated between goroutines, ensure a happens-before edge (channel, mutex, atomic, WaitGroup, `Once`) connects the write to the read. If no edge connects them, it is a data race.
- **Write data-race-free code and reason as if sequentially consistent.** The SC-DRF guarantee lets you keep your intuitive SC mental model *provided* you synchronize correctly. Achieve DRF via synchronization, then reason with interleavings.
- **Prefer channels and language primitives over hand-rolled ordering.** Channels, `sync.Once`, mutexes, and WaitGroups encapsulate correct happens-before edges. Hand-rolled flags, spins, and double-checked locks are memory-model traps.
- **Use the strongest memory ordering by default.** Go and Java give you sequentially-consistent atomics; use them. Reach for weaker ordering (C++/Rust `relaxed`, `acquire`/`release`) only with expertise and measured need.

### 9.2 Concrete rules

- **Never spin on or read an unsynchronized shared flag** — make it atomic or use a channel.
- **Never hand-roll double-checked locking** — use `sync.Once` or an atomic/volatile reference.
- **Run `go test -race` in CI** — it detects the missing happens-before edges that cause memory-model bugs.
- **Test concurrent code on weakly-ordered hardware (ARM)** or under tools that expose weak ordering, to catch bugs x86 masks.
- **Route every cross-goroutine data transfer through a happens-before-establishing operation** — ideally a channel (which carries the edge with the data).
- **Do not manipulate memory barriers directly** — use the higher-level primitives that emit them correctly.

### 9.3 When to use atomics vs. channels vs. mutexes for ordering

For establishing happens-before edges, the choice among mechanisms follows chapter 02's guidance, refined by the memory model. Use a **channel** for transferring ownership of data between goroutines — the send→receive edge carries the visibility guarantee, and this is the idiomatic, correct-by-construction Go approach. Use a **mutex** for protecting shared state accessed by multiple goroutines — the unlock→lock edge publishes each holder's writes to the next. Use an **atomic** for a single shared flag or pointer accessed lock-free — the store→load edge publishes efficiently. All three establish happens-before; the choice depends on whether you are transferring ownership (channel), protecting shared state (mutex), or publishing a single value (atomic).

A useful decision heuristic that cuts through the three-way choice is to ask "how many variables, and mutable or immutable?" If you are moving *one* piece of data whose ownership passes cleanly from producer to consumer, a channel is the natural and idiomatic fit — it bundles the edge with the handoff and reads cleanly. If you are protecting *several* related variables that must be updated together as a unit (an invariant spanning multiple fields), a mutex is right, because it lets you bracket the whole multi-variable critical section under one edge. If you are publishing a *single* value or pointer that is read far more often than written, an atomic gives lock-free reads and is the performance-conscious choice, provided the pointed-to data is immutable. Notice the pattern: channels for *transfer*, mutexes for *multi-variable invariants*, atomics for *single-value read-mostly publication*. When you find yourself wanting an atomic on several variables that must change together, that is the signal you actually need a mutex (or an atomic pointer to an immutable struct holding all of them), because atomics protect each variable independently and cannot enforce a multi-variable invariant. Matching the mechanism to the *shape* of the data — one vs. many, transferred vs. shared, mutable vs. immutable — is more reliable than memorizing which primitive to use.

### 9.4 Reason about the whole set of accesses, not one at a time

A best practice specific to memory-model correctness is to reason about the *entire set* of accesses to a shared variable together, not each access in isolation, because correctness is a property of the whole set. For every shared variable, enumerate all the places it is read and written, and verify that every pair of conflicting accesses (same variable, at least one write) is connected by a happens-before edge. A single access reached through an unsynchronized path breaks the whole thing, even if every *other* access is properly synchronized — the one unsynchronized access races with the synchronized ones. This is why "I added a lock" is insufficient reasoning; the question is "does *every* access go through the edge?" This whole-set reasoning is exactly what the §5.10 analysis template formalizes and what the race detector automates (it checks all exercised access pairs). Practicing it — mentally walking every access site for each shared variable — is the discipline that catches the "one forgotten unsynchronized read" bug that per-access reasoning misses.

A practical technique that operationalizes whole-set reasoning is to *encapsulate* the shared variable so that there is exactly one place its accesses can occur, making the set trivially enumerable. If a shared variable is a private field of a struct and *every* access goes through methods that take the lock (or the channel, or the atomic), then the set of access sites is bounded by the struct's method set, and you can verify each method establishes the edge — rather than searching the entire codebase for stray accesses. This is why the "monitor" pattern (data plus its lock bundled in one type, all access through methods) is so effective: it converts the unbounded, error-prone question "does every access anywhere establish the edge?" into the bounded, checkable question "does every method of this type establish the edge?" Encapsulation does not change the memory model, but it dramatically shrinks the surface you must reason about, which is why the most robust concurrent code makes shared state private and forces all access through a small, auditable interface. Whole-set reasoning is far easier when the whole set is small by construction.

### 9.5 When NOT to reach for weak ordering

Do not use weaker-than-sequential-consistency memory ordering (C++/Rust `relaxed`, or hand-crafted acquire/release) unless you are a memory-model expert *and* profiling shows the ordering is a measured bottleneck *and* you can prove the weaker ordering is correct *and* you test on weak hardware. The performance gain from weaker ordering is usually small, and the risk — bugs that manifest only on weak hardware under specific timing, among the hardest bugs in software — is large. For the overwhelming majority of code, the strongest (default) ordering is the right choice: it is correct, intuitive, and only marginally slower. Weak ordering is a specialist's tool for the rare hot path, not a default.

### 9.6 Document what establishes each edge

Just as chapter 02 recommended documenting the lock-to-data association, memory-model correctness benefits from documenting *what happens-before edge* makes each piece of cross-goroutine sharing safe. A comment like "`config` is published via `atomic.Pointer`; readers load it lock-free" or "results are transferred to main via the `results` channel (send→receive edge)" records the reasoning that makes the code correct, so a future maintainer does not accidentally break the edge (e.g., by reading the shared data through a different, unsynchronized path). Because memory-model correctness rests on the *whole set* of accesses going through the right edges — and because a single unsynchronized access breaks it — the reasoning that ties them together must be written down or it will erode as the code changes. Teams that document their publication and sharing edges have far fewer memory-model regressions than those that leave the reasoning implicit, because the documentation makes the invariant visible and defends it against well-meaning changes that would otherwise reintroduce a race.

### 9.7 Prefer immutability and ownership transfer

The deepest best practice, echoing the whole phase, is to minimize the need for memory-model reasoning by minimizing shared mutable state. *Immutable* data can be shared freely with no data races (no writes to race on) and needs only safe *publication* (one happens-before edge at publication time, then read-only forever). *Ownership transfer* (via channels) means only one goroutine accesses each piece of data at a time, so there are no concurrent conflicting accesses to reason about. Both strategies sidestep the subtlest memory-model traps: immutable data cannot have a data race after publication, and transferred-ownership data cannot have concurrent access. When you find yourself reasoning hard about happens-before edges on mutable shared state, consider whether immutability or ownership transfer could eliminate the reasoning entirely — the memory-model bug you design out is far safer than the one you carefully reason around.

This best practice has a name worth knowing — *confinement* — and it comes in two flavors that together cover most cases. *Thread confinement* keeps data accessible to only one goroutine, so it is never shared and thus never races (goroutine-local state, or data reached only through a single owner); the extreme, cleanest form is ownership transfer via channels, where confinement moves from one goroutine to another atomically. *Immutable sharing* allows many goroutines to touch the data but forbids any of them to mutate it, so there are no conflicting accesses. Both flavors work by *removing the conflict* rather than *ordering the conflict* — confinement means no concurrent access exists, immutability means no write exists — and removing the conflict is categorically safer than synchronizing it, because there is nothing left to get wrong. The design instinct to cultivate is to reach for confinement or immutability *first* and fall back to synchronized mutable sharing only when the data genuinely must be both shared and mutated concurrently. Most shared state, examined honestly, does not need to be both, and recognizing that is how experienced concurrent programmers avoid most of the bugs this chapter warns about — not by reasoning about edges more cleverly, but by arranging that fewer edges are needed at all.

---

## 10. Glossary

The vocabulary of memory models and happens-before. Precise definitions matter because this is the most formal topic in the phase and imprecision breeds subtle bugs. Pay special attention to the trio *visibility*, *ordering*, and *atomicity* (the three phenomena a memory model governs), to the pair *acquire*/*release* (the mechanism of happens-before edges), and to the precise definition of *data race* (conflicting accesses not ordered by happens-before), because these are the concepts whose imprecise understanding causes the most memory-model bugs. Where a term names a guarantee, note carefully what it does *and does not* promise — for instance, atomicity promises indivisibility but not, by itself, ordering.

- **Memory (consistency) model** — A formal specification of when writes become visible across execution units and in what order.
- **Sequential consistency (SC)** — The model where all operations appear in a single global order, program order preserved; the intuitive ideal.
- **Relaxed memory model** — A model permitting reordering and delayed visibility for performance; requires explicit ordering.
- **Total Store Order (TSO)** — x86's relatively strong model: SC except store-load reordering.
- **Happens-before (→)** — A partial order over operations; if A → B, A's writes are guaranteed visible to B.
- **Sequenced-before / program order** — Happens-before within a single execution unit, by source order.
- **Synchronization edge** — A happens-before edge established across units by paired synchronization operations.
- **Concurrent (operations)** — Operations not ordered by happens-before; no guarantee about their relative order or visibility.
- **Data race** — Two conflicting accesses (same location, ≥1 write) not ordered by happens-before; undefined behavior.
- **Data-race-free (DRF)** — A program where all conflicting accesses are ordered by happens-before.
- **SC-DRF** — The guarantee that a data-race-free program behaves as if sequentially consistent.
- **Visibility** — Whether a write by one unit is seen by another.
- **Ordering** — The order in which one unit's operations appear to another.
- **Reordering** — Compiler or CPU changing operation order (correct single-threaded, visible cross-thread).
- **Store buffer** — A per-core queue holding writes before they reach cache; a source of delayed visibility and reordering.
- **Cache coherence** — The protocol propagating writes between cores' caches (with delay).
- **Acquire semantics** — An operation after which subsequent operations cannot be reordered before it (subscribe).
- **Release semantics** — An operation before which prior operations must complete and become visible (publish).
- **Memory barrier / fence** — A CPU instruction forbidding certain reorderings across it.
- **Atomic operation** — An indivisible operation that also establishes ordering per its memory-order spec.
- **volatile (Java)** — A keyword giving a variable sequentially-consistent (happens-before-establishing) semantics.
- **Publication** — Making a constructed object visible to other units, requiring proper ordering.
- **Double-checked locking (DCL)** — A lazy-init idiom that is broken without proper publication ordering.
- **Java Memory Model (JMM)** — Java's memory model, revised by JSR-133 (2004).
- **Go memory model** — Go's memory model (go.dev/ref/mem), SC-DRF with enumerated happens-before edges.
- **Causal consistency** — The distributed consistency model preserving happens-before ordering.
- **Logical clock (Lamport)** — A distributed mechanism capturing the happens-before relation without physical time.

---

## 11. Further reading

Start with Lamport's foundational papers and the language memory-model specifications. Lamport defined both sequential consistency and (for distributed systems) the happens-before relation; the language specs are the authoritative references; the JSR-133 materials document the hard-won lessons. If you read only a few, make them Lamport's 1978 happens-before paper (the origin of the central relation, defined for distributed systems), the Go Memory Model document (short, authoritative, and directly relevant), and Preshing's accessible blog posts on lock-free programming and acquire/release (which make the abstract barrier concepts concrete). Lamport's 1978 paper is especially worth reading now, before the distributed-systems material, because it *is* the bridge: it introduces happens-before for distributed systems, and recognizing it as the same relation you learned here for shared memory is the "aha" that connects the two halves of the curriculum.

- Lamport, *"Time, Clocks, and the Ordering of Events in a Distributed System"* (1978) — the origin of happens-before (for distributed systems!).
- Lamport, *"How to Make a Multiprocessor Computer That Correctly Executes Multiprocess Programs"* (1979) — sequential consistency.
- The Go Memory Model — https://go.dev/ref/mem — the authoritative Go specification.
- Manson, Pugh, Adve, *"The Java Memory Model"* (JSR-133, 2005) — the revised JMM and its rationale.
- Boehm & Adve, *"Foundations of the C++ Concurrency Memory Model"* (2008) — the C++ model and its ordering spectrum.
- Preshing, *"An Introduction to Lock-Free Programming"* and related blog posts — excellent accessible treatments of acquire/release and barriers.
- Herlihy & Shavit, *The Art of Multiprocessor Programming* — rigorous treatment of memory consistency.
- McKenney, *Is Parallel Programming Hard...* — deep coverage of memory barriers and ordering.
- Sorin, Hill, Wood, *A Primer on Memory Consistency and Cache Coherence* — the definitive hardware-level treatment.
- Kleppmann, *Designing Data-Intensive Applications* — the distributed consistency models that generalize this chapter.

---

## 12. Test your understanding

Attempt each before reading the answer; verbalizing exposes gaps. The questions progress from conceptual definitions through applied reasoning to interview-style synthesis and the distributed connection.

Attempt each before reading the answer; verbalizing exposes gaps. Because this is the most abstract chapter, the questions emphasize *reasoning* — being able to explain *why* a mechanism provides visibility, not just that it does. The interview questions in particular reward the ability to connect the memory model to its consequences (why a mutex gives visibility, why DCL is broken) and to the distributed setting (why happens-before is the distributed backbone), which is exactly the understanding that distinguishes deep from superficial knowledge of the topic.

**Q1 (conceptual).** What is the happens-before relation, and what does A → B guarantee?

*Answer:* Happens-before (→) is a partial order over a program's memory operations, built from program order (within a unit) and synchronization edges (across units), and closed transitively. If A → B, then all memory writes made by or before A are guaranteed *visible* to B, and A appears to occur before B. Crucially, if there is *no* happens-before relation between two operations, there is no guarantee about their relative order or visibility — they are concurrent. This is why establishing happens-before edges (via synchronization) is how you guarantee visibility, and why a data race is precisely two conflicting accesses not ordered by happens-before. A strong answer emphasizes the word *partial*: happens-before does not order every pair of operations, only those connected by program order or a chain of synchronization edges — and the unordered (concurrent) pairs are exactly where the danger lies, because for them the memory model guarantees nothing.

A further point that distinguishes a deep answer is to name happens-before's formal properties — irreflexive, antisymmetric, transitive, hence a *strict partial order* — and to note that "concurrent" is precisely the *incomparability* relation of that order (neither A → B nor B → A). Tying this to the distributed setting earns extra credit: vector clocks compute exactly this partial order, returning before/after/concurrent, so the same algebraic structure you invoke to reason about a data race here is what a distributed system computes to detect concurrent (conflicting) updates. This shows the interviewer you understand happens-before not as a rule of thumb but as a mathematical object with known properties that recur across the field.

**Q2 (conceptual).** Why is sequential consistency not what real hardware provides, and what do we get instead?

*Answer:* Sequential consistency (a single global order all cores agree on, program order preserved) is *expensive* — it forbids the performance optimizations modern CPUs depend on: store buffers, out-of-order execution, speculative execution, and delayed cache coherence all violate strict SC. Enforcing it would require barriers around every access, crippling performance. So real hardware provides *relaxed* memory models (x86's TSO, ARM's weaker model) that permit reordering, and languages provide memory models that grant the *illusion* of SC only for data-race-free (properly synchronized) programs — the SC-DRF guarantee. You reason as if under SC *provided* you synchronize correctly.

A good elaboration: the deep insight of SC-DRF is that most programmers get to keep their intuitive (SC) mental model *for free*, as long as they follow the discipline of synchronizing shared access. The relaxed hardware runs fast, but a correctly-synchronized program cannot *observe* the relaxations (they are hidden between synchronization points), so it behaves as if sequentially consistent. The relaxations only become observable when you have a data race — at which point you have violated the discipline and the model owes you nothing. So SC-DRF is a bargain that gives you performance (relaxed hardware) and simplicity (SC reasoning) simultaneously, in exchange for the one obligation of synchronizing shared access. This is why the practical advice is "just synchronize and reason as if sequentially consistent" rather than "reason about relaxed memory ordering" — the latter is only necessary for expert lock-free code that deliberately forgoes the SC-DRF bargain for performance.

**Q3 (conceptual).** Explain acquire and release semantics and how they establish a happens-before edge.

*Answer:* A *release* operation (e.g., mutex Unlock, atomic store-release) is a one-way barrier: all operations before it must complete and become visible before the release takes effect (nothing before it can move after it). An *acquire* operation (e.g., mutex Lock, atomic load-acquire) is the opposite one-way barrier: all operations after it happen after the acquire (nothing after it can move before it). When a release by one unit is matched by an acquire by another unit that reads what the release published, they establish a happens-before edge: everything before the release is guaranteed visible after the acquire. This is the precise mechanism behind "unlock publishes, lock subscribes" — release publishes, acquire subscribes.

A strong elaboration notes that the edge requires *both* halves and that they must be *paired by the acquire reading what the release wrote* — an acquire that reads a *different* value (not the one the release stored) establishes no edge with that release. This is why a common lock-free bug is having a release on the store but a plain (non-acquire) load on the read, or vice versa: only one side of the barrier exists, so no happens-before edge forms and the surrounding data is not published. The interviewer is often probing whether you know the edge is a *matched pair* over a *matched value*, not a property of either operation alone; saying "release publishes, acquire subscribes, and the edge exists only when the acquire actually observes the release's write" demonstrates that precision.

**Q4 (applied).** A goroutine spins on `for !done {}` where another sets `done = true` (a plain bool). It sometimes hangs forever. Why, and how do you fix it?

*Answer:* There is no happens-before edge between the write `done = true` and the reads `!done`, so the memory model gives no guarantee the spinner ever sees the write. The compiler may hoist the read out of the loop (looping forever on a cached `false`), or the CPU may not propagate the write to the spinning core. The fix is to establish a happens-before edge: make `done` an `atomic.Bool` (store/load establishes the edge and prevents hoisting), or — more idiomatically — signal completion via a channel (`close(done)` / `<-done`), whose send/receive edge both signals and publishes. Running under `-race` flags the original as a data race. A thorough answer notes that the bug has *two* dimensions — the compiler may hoist the read (a compiler-level failure), and the write may not propagate (a hardware-level failure) — and that the atomic (or channel, or lock) fixes both, because it constrains both the compiler (no hoisting across the atomic) and the hardware (emits the barrier that forces propagation). It also notes the bug may appear more readily with optimizations enabled and on weakly-ordered hardware, which is why it can pass a naive debug-build test on x86 and fail in an optimized production build on ARM.

**Q5 (applied).** Why is naive double-checked locking broken, and what is the correct approach?

*Answer:* Naive DCL checks a reference without a lock (fast path) and initializes under a lock if null. It is broken for two reasons: the fast-path read is unsynchronized (a data race), and — even ignoring that — the write that publishes the reference (making it non-null) can be reordered *before* the writes that construct the object's fields, so a fast-path thread can see the reference as non-null while the object is only partially constructed, and use it. The correct approach is to establish a happens-before edge on the publication: use `sync.Once` (Go) or a `volatile`/atomic reference (Java), which insert the barriers guaranteeing the constructing writes happen-before the publishing write is observed. These encapsulate correct publication so you never hand-roll it.

**Q6 (applied).** Your concurrent code passes all tests on your x86 machine but fails intermittently in production on ARM servers. What is a likely cause?

*Answer:* A missing happens-before edge that x86's strong memory model (TSO) accidentally masked but ARM's weaker model exposes. x86 does little reordering, so code relying on ordering the *language* memory model does not guarantee can work by luck on x86; ARM reorders far more, exposing the missing edge as a real bug (stale reads, out-of-order visibility). The fix is to establish the proper happens-before edges (atomics, channels, locks) rather than relying on x86's incidental strong ordering, and to test on ARM (or under weak-ordering simulation) and with `-race`. This is an increasingly common failure mode as ARM proliferates. The key conceptual point to articulate is that you should program against the *language* memory model's guarantees, not the *hardware*'s: the language model is deliberately weaker than any target hardware so a single program runs correctly everywhere, and the compiler adds whatever barriers each hardware needs to honor the language guarantees — but only for the ordering the language *guarantees*, which you established via synchronization. Relying on x86's extra (hardware-level) strength is relying on more than the language promises, which breaks when the compiler targets weaker hardware that adds no barriers you did not request.

**Q7 (interview).** Explain, using the memory model, why a mutex provides not just mutual exclusion but memory visibility.

*Answer:* A mutex's `Unlock` has release semantics and `Lock` has acquire semantics, and the memory model specifies that the n-th `Unlock` of a mutex happens-before the (n+1)-th `Lock` of the same mutex. This happens-before edge means all writes a goroutine made while holding the lock (before Unlock) are guaranteed visible to the next goroutine that acquires the lock (after Lock). So the mutex provides two services: mutual exclusion (only one holder at a time, from the lock's exclusion property) *and* memory visibility (each holder sees the accumulated writes of all previous holders, from the Unlock→Lock happens-before edge). The visibility is why a mutex is not just a gate but a *publication mechanism*, and why a plain boolean "is-locked" flag cannot substitute for a mutex — the flag establishes no happens-before edge, so it provides exclusion (maybe) but not visibility.

**Q8 (interview).** How does the happens-before relation of the memory model connect to distributed systems, and why does that connection matter?

*Answer:* The happens-before relation is *literally the same relation* Lamport defined for distributed systems in 1978 — he defined it for distribution first, then it was applied to memory models. In both settings it is a partial order built from program order (within a unit/node) plus communication edges (channel send/receive within memory; message send/receive across nodes), closed transitively, and it defines which events' effects are guaranteed ordered and visible. Memory consistency models (SC, causal, relaxed) correspond directly to distributed consistency models (linearizability/SC, causal consistency, eventual consistency). The difference is the substrate: shared memory establishes happens-before edges cheaply via synchronization primitives, while distributed systems must *reconstruct* the relation from message exchanges using logical clocks (since there is no shared memory and no global clock). This connection matters because mastering happens-before in the tractable shared-memory setting is direct preparation for distributed consistency: the central reasoning tool of distributed systems is the same one you learn here, so the distributed material builds on a familiar foundation rather than an alien concept. Concretely, when you later study causal consistency or vector clocks, you are applying this chapter's happens-before relation to an unreliable network.

---

## 13. Hands-on exercises

Run every Go exercise under `-race`. Several exercises ask you to *observe* a memory-model bug — though note that some (like reordering surprises) may only manifest on weakly-ordered hardware, which is itself a lesson. This is an important caveat: unlike the hazards of chapter 03 (which you can often reliably provoke), some memory-model bugs are *hard to reproduce* even when present, because the specific reordering or visibility failure depends on hardware and timing. This difficulty of reproduction is itself the central lesson of the chapter — it is precisely why you must rely on the race detector (which flags the *pattern*, not the manifestation) and on reasoning about happens-before edges, rather than on observing failures. So where an exercise's bug is hard to provoke, treat that as confirmation of why memory-model reasoning and tooling matter more than testing here.

**Exercise 1 (starter) — The stale-flag bug.** Write the spin-on-plain-flag program (§5.1). Run it under `-race` and observe the reported data race. Try to make it hang (compile with optimizations). Then fix it three ways — with `atomic.Bool`, with a channel, and (conceptually) explain how a mutex-protected flag would work — and confirm `-race` is clean and it terminates. Write a note explaining the missing happens-before edge and how each fix establishes one. *Goal:* experience the archetypal visibility bug and its cure.

As an extension of this exercise, disassemble or examine the compiler's output (with `go build -gcflags=-S`) for both the plain-flag and atomic-flag versions of the loop, and locate the difference: in the plain version you should see the read hoisted or the loop reduced, while in the atomic version the load appears inside the loop and (on ARM) is accompanied by the acquire instruction. Seeing the *actual generated code* differ is the most convincing possible demonstration that the atomic changes what the compiler emits, not merely what the hardware does. Write a short note comparing the two disassemblies and identifying exactly which instruction (or absent instruction) corresponds to the missing versus established happens-before edge. *Bonus goal:* connect the abstract memory-model guarantee to the concrete machine instructions your code compiles into.

**Exercise 2 (starter) — Verify happens-before via WaitGroup.** Write a program where workers each write a distinct index of a shared slice and main reads the slice after `wg.Wait()`. Confirm it is race-free under `-race`, then *remove* the `WaitGroup` (read the slice while workers might still be running) and observe the race detector flag it. Explain, in happens-before terms, why the WaitGroup version is safe (Done → Wait publishes the writes) and the removed-WaitGroup version is a race. *Goal:* see how a WaitGroup establishes happens-before.

**Exercise 3 (intermediate) — Safe publication with atomic.Pointer.** Implement a configuration that is published via `atomic.Pointer` and read concurrently by many goroutines (§5.5). Ensure updates publish a *new* immutable Config (copy-on-write) rather than mutating the existing one. Verify race-free under `-race` with concurrent readers and an occasional writer. Then deliberately introduce a bug (mutate the published Config in place) and observe the race. Explain how the atomic pointer carries the happens-before edge for the whole Config. *Goal:* master safe publication and the immutable-snapshot pattern.

**Exercise 4 (intermediate) — sync.Once vs. broken DCL.** Implement lazy initialization two ways: correctly with `sync.Once`, and incorrectly with naive double-checked locking using a plain pointer. Run both under `-race`; observe the DCL version flagged as a data race. Write up why the DCL version is broken (the publishing write can be reordered before the constructing writes) and how `sync.Once` fixes it (encapsulating the correct happens-before edge). *Goal:* internalize the double-checked-locking trap and why language primitives solve it.

**Exercise 4b (intermediate) — Explore hardware differences.** If you have access to both an x86 machine and an ARM machine (e.g., an Apple Silicon Mac or an ARM cloud instance), write a program with a deliberate reordering-dependent race (write data, set a *plain* flag; read flag, read data) and run it many times on both. You may find it behaves differently — the reordering surprise (flag set but data stale) is more likely to appear on ARM's weaker model than on x86's TSO. (It may be hard to provoke reliably even on ARM, which is itself a lesson about how subtle these bugs are.) Then run it under `-race` on both, and observe the detector flags it regardless of hardware. Write up why the same code can behave differently on different hardware and why relying on the language memory model (not the hardware you tested on) is essential. *Goal:* experience, or at least reason concretely about, hardware memory-model differences.

**Exercise 5 (project) — A happens-before analyzer / logical-clock simulator.** Build a small simulator that models goroutines performing operations (local computations, channel sends, channel receives, lock/unlock) and tracks the happens-before relation among all operations, assigning each a *Lamport timestamp* (a logical clock: increment on each local op, and on receive set the clock to max(local, received)+1). Then, for any two operations, your tool should report whether one happens-before the other or they are concurrent, and it should flag any pair of conflicting accesses to a shared variable that are concurrent (a data race). Test it on several programs (a correct channel-based one, a racy one, a mutex-protected one) and verify it correctly identifies races and orderings. As a stretch, extend the Lamport clock to a *vector clock* (which can detect concurrency precisely, not just order) and compare. Write a design doc connecting your simulator's happens-before tracking to (a) how the race detector works and (b) how logical clocks establish causal ordering in distributed systems. *Goal:* implement the happens-before relation and logical clocks directly — the deepest possible understanding of this chapter, and a direct bridge to the distributed-systems material on logical clocks and causal ordering.

A design note for this project, since it is the most ambitious exercise: keep your simulator *deterministic given a seed*, as the project conventions require, so that a given interleaving is reproducible and your happens-before analysis is verifiable against a known execution. Model each operation as an event with a source unit, a type (local, send, receive, lock, unlock), and a target (which channel or lock), and build the happens-before graph explicitly as edges, then compute reachability to answer "does A happen-before B?" This explicit-graph approach mirrors how vector clocks work and makes the connection to the distributed material tangible: your Lamport-timestamp version can only *totally order* events consistent with happens-before (it may impose order on concurrent events, which is a known limitation of scalar clocks), whereas your vector-clock stretch goal can *detect concurrency exactly* (two events are concurrent iff neither's vector dominates the other). Contrasting the two in your write-up — scalar clocks give a consistent total order but lose concurrency information, vector clocks preserve the full partial order — is precisely the insight that motivates vector clocks in distributed systems, so this exercise doubles as a preview of that material.

**Exercise 6 (stretch) — Benchmark the cost of ordering.** Write a microbenchmark comparing the throughput of: a plain (racy, unsafe) counter increment; an `atomic.Int64` increment (sequentially consistent in Go); and a mutex-protected increment. Run under increasing goroutine counts and measure operations per second. You should observe that the atomic is faster than the mutex (no blocking) but slower than the unsafe plain increment (which is not even correct), quantifying the *cost* of the ordering guarantees the memory model provides. Then, if you use C++ or Rust, extend the experiment to compare `relaxed`, `acquire`/`release`, and `seq_cst` atomic orderings, observing that weaker orderings are faster (fewer barriers) — and reflect on the correctness risk that speed carries. Write up the results as a concrete illustration of the performance-vs-correctness trade-off (§2.8): stronger ordering costs performance, and the SC-DRF bargain (correct code via strong-enough ordering) is what lets you get correctness at acceptable cost. *Goal:* measure the real cost of memory-ordering guarantees and internalize the performance-correctness trade-off empirically.

---

## 14. Common misconceptions

Each below is a plausible-but-wrong belief that produces subtle, hardware-dependent bugs; the ✅ correction is especially valuable here because the wrong model leads to bugs that pass tests and appear only in production on specific hardware. The common root of all five is the *shared-array intuition* — the belief that memory is a single shared array with instant, ordered, atomic visibility. That intuition is the model of sequential consistency, which is the *ideal* but not the *reality*; real hardware provides relaxed visibility and ordering, and you get SC-*behavior* only for correctly-synchronized (data-race-free) code. Every misconception below is a case of applying the shared-array intuition where the memory model does not license it, and every correction is an instance of the same fix: rely on happens-before edges, established by synchronization, for any cross-thread visibility or ordering.

**❌ Misconception 1: "Memory is a shared array; a write by one thread is instantly visible to all others."**
**✅ Reality:** On real hardware, a write goes into a store buffer, propagates through caches with delay, and other cores read possibly-stale cached copies — and writes can be reordered. Visibility is *not* automatic; it is guaranteed only where a happens-before edge (established by synchronization) connects the write to the read. The intuitive shared-array model (sequential consistency) is the *ideal*, not the reality, and you only get SC-*behavior* for data-race-free code.

**❌ Misconception 2: "As long as I don't access a variable simultaneously, I don't need synchronization."**
**✅ Reality:** Even non-simultaneous access needs a happens-before edge for *visibility*. A thread that writes a flag and another that reads it much later can still see a stale value indefinitely without a synchronizing operation between them (the stale-flag infinite loop). Visibility requires an actual happens-before edge, not merely the absence of simultaneity. "They never touch it at the same time" does not make unsynchronized access safe.

**❌ Misconception 3: "Writes happen in the order I wrote them."**
**✅ Reality:** Both the compiler and the CPU reorder operations for performance (correct single-threaded, visible cross-thread). Under a relaxed memory model, another thread can observe your writes in a different order than program order — seeing a later write before an earlier one. Ordering across threads is guaranteed only where you establish it with synchronization (barriers via acquire/release, locks, atomics). "Write data, then set a plain flag" is broken because the flag can be seen before the data.

**❌ Misconception 4: "Double-checked locking is a clever, correct optimization."**
**✅ Reality:** Naive double-checked locking is *broken*: the fast-path read is a data race, and the publishing write can be reordered before the constructing writes, exposing a partially-built object. It fooled experts for years (the Java DCL debacle). Use `sync.Once` (Go) or a `volatile`/atomic reference (Java), which encapsulate the correct publication ordering. Hand-rolled lazy initialization is a memory-model trap.

**❌ Misconception 5: "If it works on my machine and passes tests, my concurrent code is correct."**
**✅ Reality:** Memory-model bugs are nondeterministic and hardware-dependent. Code can work perfectly on x86 (strong ordering) and fail on ARM (weak ordering), or work in tests and fail under production timing. Passing tests — especially on x86 without `-race` — does not prove memory-model correctness. You must run `-race`, reason about happens-before edges, and ideally test on weak hardware. Correctness is established by *reasoning about the memory model*, not by test passes.

---

## 15. Summary and connections

If you retain only a few ideas from this chapter, make them these. Memory is *not* a shared array with instant, ordered visibility — writes are buffered, cached, and reordered for performance. Cross-unit visibility and ordering are guaranteed *only* where a happens-before edge, established by synchronization, connects the operations. A data race is precisely a missing happens-before edge between conflicting accesses, and it is undefined behavior. Write data-race-free code and the SC-DRF guarantee lets you reason as if memory were simple (sequentially consistent). And this same happens-before relation is the backbone of distributed consistency. Everything else is elaboration on these load-bearing points.

This chapter answered the deepest question underlying all of concurrency: *when, exactly, is a write by one execution unit guaranteed to be visible to a read by another?* The answer is the **memory model** and its central tool, the **happens-before relation**. The counterintuitive foundation is that memory is *not* a shared array with instant, ordered visibility — writes sit in store buffers, propagate through caches with delay, and are reordered by both compiler and CPU for performance. So visibility and ordering are guaranteed *only* where a happens-before edge, established by synchronization, connects the operations. A **data race** is precisely two conflicting accesses not ordered by happens-before, and the practical goal is a **data-race-free** program, which — by the **SC-DRF** guarantee — behaves as if sequentially consistent, letting you keep your intuitive mental model *provided* you synchronize correctly.

Several ideas form the durable core. **Happens-before** is a transitive partial order built from program order plus synchronization edges; if A → B, A's writes are visible to B; if no edge connects two operations, they are concurrent with no guarantees. **Acquire/release** semantics are the mechanism: a release publishes (prior writes become visible), a matching acquire subscribes (subsequent reads see them), together forming a happens-before edge — the precise reason "unlock publishes, lock subscribes." **Memory barriers** are the hardware reality beneath, which the high-level primitives emit correctly so you rarely touch them. And every synchronization primitive of chapter 02 is, at bottom, a *mechanism for establishing happens-before edges*: the mutex (unlock → lock), the channel (send → receive), `sync.Once` (the single Do → every return), the WaitGroup (Done → Wait), atomics (store → load). Seeing synchronization as "establishing happens-before" unifies the entire phase.

The connections backward complete the phase's arc. Chapter 01 gave the execution units that share memory; chapter 02 the synchronization primitives that make sharing safe; chapter 03 the hazards those primitives prevent and cause. This chapter is the formal foundation under all of them: it defines the visibility guarantee chapter 02 asserted (via happens-before edges), gives the rigorous definition of the data race chapter 03 hunted (a missing happens-before edge), and explains *why* the primitives work (they establish the edges). The race detector, which recurred throughout, is now fully understood: it tracks the happens-before relation and flags conflicting accesses not ordered by it. The whole foundations phase coheres around this: execution units share, primitives establish happens-before edges to make sharing safe, hazards arise from missing or misused edges, and the memory model is the precise accounting of it all.

The connection forward is the chapter's most consequential, because the happens-before relation is *the* central conceptual tool of distributed systems — introduced here, for shared memory, in its simplest form. Lamport defined happens-before for distributed systems first (1978); it is the *same relation*, with message send/receive playing the role of channel send/receive, and logical clocks (Lamport, vector) playing the role of synchronization primitives — reconstructing over an unreliable network the edges that shared memory establishes cheaply. Memory consistency models (sequential, causal, relaxed) are the local prototypes of distributed consistency models (linearizability, causal, eventual). When you next study logical clocks, causal consistency, and consensus, you will recognize happens-before as the familiar backbone, and the memory-model reasoning you practiced here — "for cross-unit visibility, find the happens-before edge" — is exactly the reasoning you will apply, via logical clocks, to establish causal ordering across machines. This chapter, the theoretical capstone of the concurrency foundations, is thus also the doorway to the distributed-systems material: it forges the single most important tool you will carry across that threshold.

---

## 16. Notation / quick reference

| Symbol / term | Meaning |
|---|---|
| A → B | A happens-before B: A's writes visible to B, A ordered before B |
| Sequenced-before | Happens-before within one execution unit (program order) |
| Synchronization edge | Cross-unit happens-before (channel, mutex, atomic, etc.) |
| Concurrent | Not ordered by happens-before; no guarantees |
| Data race | Conflicting accesses (≥1 write) not ordered by happens-before |
| DRF | Data-race-free: all conflicting accesses ordered by happens-before |
| SC | Sequential consistency: single global order, program order kept |
| SC-DRF | DRF programs behave as if sequentially consistent |
| TSO | Total Store Order (x86): SC except store-load reorder |
| Acquire | Barrier: later ops can't move before it (subscribe) |
| Release | Barrier: earlier ops must complete/publish before it (publish) |
| Memory barrier / fence | CPU instruction forbidding reordering across it |
| `volatile` (Java) | Variable with SC/happens-before semantics |
| `atomic.*` (Go) | Sequentially-consistent atomic; establishes happens-before |
| Store buffer | Per-core write queue; source of delayed visibility |

**Happens-before edges in Go, condensed:**
- Program order within a goroutine.
- `go f()`: before the `go` → f's start.
- Channel send → receive; close → receive-returns-closed; unbuffered recv → send-completes.
- Mutex: n-th Unlock → (n+1)-th Lock.
- `sync.Once`: the single Do → every Do return.
- WaitGroup: Done calls → Wait return.
- Atomic store → atomic load that observes it.

**The three phenomena a memory model governs, condensed:**
- Visibility: is a write seen at all by another unit? (No, without an edge.)
- Ordering: in what order does another unit see operations? (Not program order, without an edge.)
- Atomicity: is an operation indivisible, or observable half-done (torn)? (Atomics/locks give atomicity.)

**Acquire/release, condensed:**
- Release (Unlock, store-release): prior ops complete & publish before it; one-way barrier.
- Acquire (Lock, load-acquire): subsequent ops happen after it; subscribe; one-way barrier.
- Release + matching acquire (that reads the release) = a happens-before edge.
- Mnemonic: acquire keeps things IN (after); release pushes things OUT (before, visible).

**The core rules, condensed:**
- Cross-unit visibility/ordering is guaranteed *only* via happens-before edges.
- No edge between conflicting accesses = data race = undefined behavior.
- Write data-race-free code → reason as if sequentially consistent (SC-DRF).
- Prefer channels / `sync.Once` / language primitives over hand-rolled ordering.
- Use the strongest atomic ordering by default; weak ordering is expert-only.
- Run `-race`; test on ARM; never trust "works on x86."
- Safe publication: construct fully, then publish through one happens-before edge.
- Immutable data needs only one publication edge, then read-only sharing forever.

**The happens-before analysis (for any shared access):**
1. For each pair of conflicting accesses (same var, ≥1 write), is there a happens-before edge?
2. Edge sources: program order, channel, mutex, Once, WaitGroup, atomic, `go`.
3. No edge → concurrent → data race → introduce an edge to fix.
4. Edges chain transitively: a write before a release is visible after any acquire that (transitively) reads what the release published.

**Conflicting accesses (when synchronization is actually needed):**
1. Two accesses conflict iff same location AND at least one is a write.
2. Read-read pairs never conflict → never need synchronization.
3. Conflicting pairs need a happens-before edge; non-conflicting pairs do not.
4. Consequence: immutable (read-only after publication) data needs no synchronization beyond its one publication edge.

**Choosing the edge-establishing mechanism (from §9.3):**
1. Transferring ownership of data between goroutines → channel (edge + handoff).
2. Protecting shared mutable state accessed by many → mutex (unlock→lock edge).
3. Publishing a single value/pointer lock-free → atomic (store→load edge).
4. One-time initialization → sync.Once (Do → return edge).
5. Waiting for a set of goroutines → WaitGroup (Done → Wait edge).

**The distributed connection, condensed:**
- Happens-before is the *same* relation Lamport defined for distributed systems.
- Channel send/receive ≈ message send/receive; sync primitives ≈ logical clocks.
- Memory models (SC / causal / relaxed) ≈ distributed consistency (linearizable / causal / eventual).
- Master happens-before here → the distributed consistency material builds on it.

**Common memory-model bugs and their fixes, condensed:**
- Spin on plain flag → hangs → make flag atomic or use a channel.
- Write data, set plain flag → reader sees flag but stale data → atomic/lock the flag.
- Naive double-checked locking → partial object → use `sync.Once` / atomic pointer.
- Works on x86, fails on ARM → relied on hardware not language guarantees → use proper edges, test on ARM.
- `relaxed` where `acquire`/`release` needed → weak-hardware bug → use strongest ordering by default.

**The three "orders" to keep distinct, condensed:**
- Program order: what you wrote.
- Execution order: what the CPU does (may differ — out-of-order execution).
- Observed order: what another thread perceives (may differ from both — buffers, coherence).
- Only happens-before edges force these to agree where you need them to.

**The one-sentence summary of the whole chapter:**
- Synchronization establishes happens-before edges; a data race is a missing edge; write data-race-free code and reason as if sequentially consistent; and this same happens-before relation is the backbone of distributed consistency.

Keeping these condensed references at hand turns the chapter's abstract theory into a working toolkit. The deeper understanding is what lets you reason about *novel* visibility questions and know *why* each primitive works; the tables are the fast path from "is this shared access safe?" to an answer. Above all, remember the unifying insight: synchronization is the act of establishing happens-before edges, a data race is a missing edge, and this same happens-before relation — forged here for shared memory — is the backbone of causal ordering in the distributed systems you will study next.
