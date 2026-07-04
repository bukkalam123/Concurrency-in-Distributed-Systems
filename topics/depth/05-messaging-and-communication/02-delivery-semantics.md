# 02 — Delivery Semantics

> **Mental model:** Think of delivery semantics as the *guarantees printed on a shipping label*. When you drop a package into a courier's hands, the label tells you what promise the courier is making. "At-most-once" is the cheap postcard: it might arrive, it might vanish in the sorting machine, but you will never receive two copies — send it and forget it. "At-least-once" is the registered letter with a return receipt: the courier keeps re-sending until you sign for it, so it *will* arrive, but if your signed receipt gets lost on the way back, the courier assumes failure and sends the letter again — and now you have two. "Exactly-once" is the fantasy label everyone wishes existed: delivered precisely one time, no loss, no duplicate. The hard truth of this file is that the fantasy label cannot be printed on the *courier's* side at all — no shipping company on Earth can guarantee it — but you, the *recipient*, can achieve the same practical outcome by writing a tracking number on every package and refusing to open one you have already processed. The courier promises "at least once"; you supply the "exactly-once *effect*" by ignoring duplicates. That collaboration is the entire subject.

> **A second analogy:** Imagine two generals on opposite hilltops who must coordinate a dawn attack, communicating only by messengers who must cross an enemy valley where they are sometimes captured. General A sends "attack at dawn"; but did the messenger get through? A cannot know unless B sends an acknowledgement — yet that acknowledging messenger might *also* be captured, so B cannot know whether A received the ack, and now B is unsure whether to attack. No finite exchange of messengers ever makes both generals *certain*, because the last messenger sent might always be the one that was captured. This is the Two Generals' Problem, and it is the reason exactly-once *delivery* is impossible: the sender can never be certain a message arrived, so it must choose between never resending (risking loss — at-most-once) and always resending until acknowledged (risking duplicates — at-least-once). There is no third option at the level of delivery. What the generals *can* do — and what real systems do — is number their messages so that a duplicate "attack at dawn #47" is recognized as the same order, not a second attack. They cannot escape the uncertainty, but they can make the uncertainty *harmless*. That is the leap from exactly-once delivery (impossible) to exactly-once effect (achievable), and mastering it is the point of this file.

### Prerequisites
- Message passing and RPC: partial failure, the ambiguous timeout, idempotency keys (file 01)
- The distributed-systems model: messages can be lost, duplicated, delayed, reordered
- The impossibility of distinguishing "crashed" from "slow," and why acks can also be lost
- Basic Go (`context`, channels, `sync`) and Python; comfort reading protocol pseudocode
- A working notion of a database transaction (atomicity) for the outbox/inbox patterns

### Builds toward
- **Message queues and event streaming** (file 03) — brokers that implement these semantics, and how Kafka approaches "exactly-once"
- **Publish-subscribe and broadcast** (file 04) — delivery guarantees generalized to one-to-many
- **Fault tolerance and recovery** (Phase 6) — retries, backoff, and dead-letter handling as survival mechanisms
- **Replication and consistency** (Phase 3) — quorum acknowledgement is delivery semantics applied to writes
- **Event-driven architectures and sagas** — long-running workflows that depend on effectively-once processing
- **Idempotent APIs and the transactional outbox** — production patterns that turn theory into shippable systems

The "builds toward" list is a dependency chain, not a loose association. Delivery semantics is the precise vocabulary for the promises a message channel makes, and *every* durable messaging system — RabbitMQ, Kafka, SQS, Pub/Sub — must be understood in these terms before you can use it correctly. The single most consequential decision when adopting any such system is "what delivery semantic does it give me, and what must *I* add to make processing correct?" Get that wrong and you will lose messages, double-process payments, or corrupt state. Get it right and you build systems that are robust against the network's relentless loss, duplication, and reordering. This file supplies the conceptual toolkit — at-most-once, at-least-once, effectively-once, acknowledgements, deduplication, the outbox and inbox patterns, ordering — on which the rest of the messaging phase and much of fault tolerance rests.

---

## 1. What is it?

### 1.1 Definition and scope

Before the formal definitions, it helps to state the punchline this whole section builds toward: there are really only two *safe* destinations — accept possible loss (at-most-once) or pay to make duplicates harmless (effectively-once) — and the middle guarantee, at-least-once, is a building block on the road to the second, not a place to stop. Keep that map in mind as the definitions unfold.

**Delivery semantics** are the formal guarantees a messaging system provides about *how many times* a sent message will be delivered to (and processed by) its recipient, in the presence of failures. These guarantees are the load-bearing vocabulary of the entire messaging phase, and precision about them pays off everywhere downstream. The three canonical semantics are **at-most-once** (zero or one deliveries — may lose, never duplicates), **at-least-once** (one or more deliveries — never loses, may duplicate), and **exactly-once** (precisely one delivery — the ideal). These are not implementation details; they are *contracts*, and choosing among them is one of the most important design decisions in any distributed system, because it determines what failure modes your application must defend against.

To situate the subject: file 01 established that the network can lose, duplicate, delay, and reorder messages, and that after a timeout a sender cannot know whether its message was processed (the ambiguous timeout). Delivery semantics take that raw unreliability and impose a *chosen* discipline on top of it. If you do nothing — send once, never retry — you get at-most-once by default, accepting loss. If you retry until acknowledged, you get at-least-once, accepting duplicates. The third option, exactly-once, is where the subject becomes genuinely deep, because — as the Two Generals' analogy foreshadowed — it is *impossible to achieve at the level of delivery* and can only be approximated at the level of *effect* through additional machinery. Untangling that impossibility from the achievable approximation is the intellectual core of this file.

It helps to distinguish three closely related notions that beginners routinely blur. **Delivery** is the act of the transport handing a message to the recipient. **Processing** is the recipient acting on the message (updating state, charging a card). **Effect** is the observable change processing produces. "Exactly-once delivery" is a claim about the first; "exactly-once processing" about the second; "exactly-once effect" about the third. The crucial insight — which we will develop at length — is that you cannot get exactly-once *delivery*, and you usually cannot get exactly-once *processing* either, but you *can* get exactly-once *effect* by making processing idempotent so that duplicate deliveries produce no additional effect. The industry term for this achievable outcome is **effectively-once** (sometimes "exactly-once semantics" in a marketing sense, which causes endless confusion).

A recurring theme is the tension between **safety** and **liveness** applied to messages. In delivery terms, a safety property is "no duplicate *effect* ever occurs"; a liveness property is "the message is *eventually* processed." At-most-once favors safety over liveness in one narrow sense (it never duplicates) at the cost of the more important liveness (it may lose the message entirely). At-least-once favors liveness (never loses) at the cost of the duplicate-effect safety — unless you restore that safety with idempotency. Effectively-once is the design that achieves *both*: never lose (via at-least-once retries) and never duplicate the effect (via idempotent, deduplicating processing). Seeing the three semantics as different points on this safety/liveness trade-off, and effectively-once as the construction that escapes the trade-off, is the mental frame that organizes everything below.

It is also worth being explicit about what delivery semantics are *not*. They are not a property of the network — the network gives you nothing but unreliable best-effort. They are not automatically provided by "using a message queue" — every broker makes specific, sometimes surprising, choices, and misreading them is a leading cause of bugs. They are not a substitute for idempotency — even a broker advertising "exactly-once" almost always requires idempotent consumers to be truly safe end-to-end. What delivery semantics *are* is a precise language for reasoning about duplication and loss, plus a set of well-understood patterns (acks, dedup, outbox, inbox) for achieving the guarantee your application actually needs. The language is the value; the patterns are how you cash it in.

### 1.2 At-most-once delivery

We begin with the simplest of the three, at-most-once, because understanding what you get "for free" clarifies what the other two must *add*. At-most-once is the natural, effortless behavior; at-least-once and effectively-once are progressively more machinery layered on top to buy stronger guarantees. Seeing at-most-once as the baseline makes the cost and purpose of each addition legible.

**At-most-once** delivery means each message is delivered zero or one times: it will never be duplicated, but it may be lost entirely. This is the semantic you get "for free" by sending a message and never retrying — the simplest possible behavior. If the message arrives, great; if it is lost, it is gone, and neither sender nor receiver takes any action to recover it. There is no acknowledgement loop, no retry, no deduplication. The implementation is trivial: fire and forget.

The appeal of at-most-once is its simplicity and low overhead. There are no retries to manage, no duplicate-detection state to maintain, no acknowledgement round trips to pay for. For workloads where an occasional lost message is genuinely acceptable, at-most-once is the correct and efficient choice. The classic examples are high-volume metrics and telemetry: if you emit a CPU-utilization sample every second and one sample is lost, the gap is invisible in the aggregate, and it would be absurd to pay for reliable delivery of every individual datapoint. Live dashboards, best-effort notifications, and cache-invalidation hints (where a miss just triggers a recompute) are similar — the cost of loss is low, and the cost of reliability machinery is not worth paying.

The danger of at-most-once is using it where loss is *not* acceptable. A payment instruction, an order, a state-machine command, a replication write — these cannot be silently dropped, and using at-most-once for them is a data-loss bug waiting to happen. The insidious part is that at-most-once *appears* to work perfectly in testing, where the network is reliable and nothing is lost; the loss only manifests under production conditions (congestion, partitions, crashes) when it is hardest to notice and most damaging. The rule of thumb: at-most-once is appropriate only when you can articulate, concretely, why losing a message is harmless — and if you cannot, you need at-least-once.

**Formal characterization.** For at-most-once, the guarantee is: for every message *m*, the number of times *m* is processed is in {0, 1}. Note what this does and does not promise. It promises no duplicates (the count never exceeds 1). It does *not* promise delivery (the count can be 0). It is, in a precise sense, the "safety without liveness" semantic: nothing bad (a duplicate) ever happens, but nothing good (delivery) is guaranteed either.

A subtle organizational hazard is worth flagging: at-most-once is frequently chosen *by accident* rather than by design. A team intends reliable delivery but, through an early ack, an auto-ack setting, or a fire-and-forget send whose success they misread as delivery, ends up with at-most-once semantics without realizing it. Because the loss only manifests under failure, the accidental choice is invisible until production. This is why it is important to be able to *name* at-most-once and recognize its signature (no ack loop, or ack-before-processing): so you can tell whether you chose it deliberately or backed into it. Deliberate at-most-once for metrics is fine; accidental at-most-once for orders is a data-loss bug wearing the costume of a working system.

### 1.3 At-least-once delivery

**At-least-once** delivery means each message is delivered one or more times: it will never be lost, but it may be duplicated. This is the workhorse semantic of real distributed systems, and it is the one you should assume by default for anything that matters. It is achieved by the sender *retrying until it receives an acknowledgement* from the receiver. If the sender does not get an ack within a timeout, it resends. Because — per the ambiguous timeout of file 01 — a missing ack could mean either the message was lost *or* the ack was lost, the sender must resend in both cases, and in the latter case (message arrived, ack lost) the resend produces a duplicate. Duplication is therefore not a bug in at-least-once; it is the *unavoidable price* of never losing a message.

The appeal of at-least-once is that it never loses data, which is what most systems actually need. Combined with idempotent processing (which we will develop into the effectively-once pattern), it becomes the pragmatic gold standard: reliable delivery with harmless duplicates. Nearly every durable message broker defaults to at-least-once, and nearly every robust RPC client (with retries) is implicitly at-least-once. When someone says "just use a message queue for reliability," they mean "use at-least-once and make your consumers idempotent."

The danger of at-least-once is *forgetting about the duplicates*. A consumer that assumes each message arrives exactly once — that increments a counter, charges a card, or appends to a ledger on every delivery — will, under the perfectly ordinary condition of a lost ack, double-count, double-charge, or double-append. This is the same double-charge disaster from file 01, now framed as a delivery-semantics issue: at-least-once *guarantees* you will occasionally see duplicates, so a non-idempotent consumer is not merely risky but *certain* to misbehave eventually. The correct mental posture is: "I am using at-least-once, therefore duplicates *will* happen, therefore my processing *must* be idempotent." There is no version of at-least-once that is safe with a non-idempotent consumer.

**Formal characterization.** For at-least-once, the guarantee is: for every message *m*, the number of times *m* is processed is in {1, 2, 3, ...} — at least 1, possibly more. This is the "liveness without duplicate-safety" semantic: something good (delivery) is guaranteed, but something bad (duplicates) may happen. The entire effectively-once construction is about *adding back* the duplicate-safety that at-least-once sacrifices, without giving up the liveness it provides.

It is worth internalizing *why* the duplicate is unavoidable rather than a fixable defect, because engineers new to at-least-once often try to "eliminate" duplicates at the delivery layer and waste enormous effort failing. The duplicate arises specifically in the case where the message *was* processed but the ack *was* lost. From the sender's viewpoint, this case is *identical* to the case where the message was lost entirely — both present as "no ack received." Since the sender must resend to cover the genuine-loss case (or else risk losing data), it *must* also resend in the ack-lost case, producing a duplicate. There is no way to send-in-one-case-but-not-the-other because the sender cannot distinguish them. The duplicate is thus a *logical consequence* of the sender's inability to tell "lost message" from "lost ack" — the same indistinguishability at the root of every impossibility in this file. You cannot engineer it away at the delivery layer; you can only neutralize it at the processing layer.

### 1.4 Exactly-once: why it is impossible at the transport, achievable as effect

**Exactly-once** delivery means each message is delivered and processed precisely one time — never lost, never duplicated. It is what everyone wants, and — this is the pivotal claim of the entire file — it is *impossible to guarantee at the level of delivery* in an asynchronous system with failures.

The impossibility is not a temporary limitation awaiting a cleverer protocol; it is a permanent boundary, provable from first principles, in the same family as the Two Generals' Problem and FLP. Accepting it up front saves enormous wasted effort and reorients you toward the achievable goal. So read the rest of this subsection not as bad news but as the most *clarifying* idea in the file: once you know exactly-once delivery cannot exist, the correct design — at-least-once plus idempotent dedup — becomes obvious and inevitable rather than one option among many. The reason is exactly the Two Generals' Problem: the sender cannot know whether its message was received, because the acknowledgement itself can be lost. Faced with a missing ack, the sender must choose: resend (risking a duplicate) or not (risking a loss). There is no third choice, and therefore no way to guarantee *exactly* one delivery. Any claim of "exactly-once delivery" at the transport layer is either false or is quietly redefining the term.

Here is the argument made rigorous. Suppose a protocol claimed exactly-once delivery. Consider the last message the sender transmits before the protocol terminates. Either the sender waits for an ack of that message or it does not. If it does not wait, the message might have been lost and the protocol terminated without delivery — violating exactly-once (a loss). If it does wait, then the *ack* becomes the new "last message," and the same argument applies to it: the ack might be lost, leaving the sender uncertain whether to resend the original. This regress never terminates in certainty — there is always a "last message" whose fate is unknown — which is precisely why no finite protocol can guarantee exactly-once delivery over a lossy channel. This is a genuine impossibility result, in the same family as FLP and the Two Generals' Problem, and no amount of engineering cleverness escapes it.

So how do systems claim "exactly-once"? They achieve exactly-once *effect* — often called **effectively-once** — by combining two achievable things: **at-least-once delivery** (retry until acked, guaranteeing no loss) and **idempotent, deduplicating processing** (recognizing and ignoring duplicates, guaranteeing no additional effect). The message may be *delivered* multiple times, but it is *processed for effect* exactly once, because the consumer detects the duplicate and skips the side effect while still acknowledging it. From the outside — looking only at the effect on the world — it appears as though the message was processed exactly once. The duplicates still happen; they are just rendered harmless.

The distinction between exactly-once *delivery* (impossible) and exactly-once *effect* (achievable) is the single most important idea in this file, and confusing them is the source of endless miscommunication. When a vendor advertises "exactly-once," they mean, at best, exactly-once effect *within their system's boundaries*, and usually only if you use their APIs correctly and often only if your consumers are *also* idempotent for effects that reach *outside* their system (like calling a third-party payment API). The honest framing is: "exactly-once delivery is impossible; exactly-once effect is achievable through idempotency and deduplication, and that is what you should build." Internalize this and you will never again be fooled by a marketing claim or build a system that double-processes because it trusted one.

**Formal characterization.** Effectively-once processing guarantees: for every message *m*, the *effect* of *m* on application state occurs exactly once, even though *m* may be *delivered* one or more times. Formally, if *f* is the effect and the consumer is idempotent with respect to *m*'s identity, then applying *f(m)* any number of times yields the same state as applying it once. The number of *deliveries* is in {1, 2, ...} (at-least-once underneath), but the number of *distinct effects* is exactly 1.

### 1.5 Acknowledgements: the heartbeat of reliable delivery

Acknowledgements are where the delivery semantic is actually *decided* in code, which is why they deserve careful study. It is tempting to treat acks as a low-level transport detail handled by the library, but as we will see, the single choice of *when* to ack determines whether your system loses messages or duplicates them — a correctness-defining decision hiding inside what looks like plumbing.

Every reliable delivery semantic rests on **acknowledgements** (acks): the receiver signals back to the sender (or broker) that it has received — and, importantly, sometimes that it has *processed* — a message. The ack is what lets the sender stop retrying. Without acks, the sender has no feedback and can only choose fire-and-forget (at-most-once) or blind, unbounded resending. The ack loop is the mechanism that turns "keep trying until it works" into a terminating, correct protocol. But acks introduce their own subtlety: *when* the receiver acks profoundly changes the delivery semantic, and getting the timing wrong is a classic and dangerous mistake.

Consider the two extreme ack timings. If the receiver acks *before* processing the message (ack-on-receipt), then a crash *after* acking but *before* processing loses the message — the sender saw the ack, stopped retrying, but the work never happened. This yields at-most-once semantics (the message can be lost). Conversely, if the receiver acks *after* successfully processing (ack-on-completion), then a crash *after* processing but *before* acking causes the sender to resend, and the message is processed again — a duplicate. This yields at-least-once semantics (the message can be duplicated). The choice of *when to ack* is therefore not an implementation nicety; it *is* the choice between at-most-once and at-least-once. There is no ack timing that yields exactly-once, which is another face of the impossibility result.

Because ack-on-completion (at-least-once) is what almost every reliable system wants, the standard rule is: **ack only after you have durably processed the message.** "Durably" is load-bearing — if you ack after processing in memory but before persisting, a crash still loses the work. The correct sequence is: receive → process → *durably persist the effect and the fact of processing* → ack. Any crash before the ack causes a safe redelivery (handled by idempotency); any crash after the ack means the work is durably done. This ordering, combined with idempotent processing, is the skeleton of effectively-once, and violating it — acking too early — is one of the most common ways teams accidentally get at-most-once when they thought they had at-least-once.

Acks also come in richer flavors that matter in practice. A **positive ack** (ack) says "processed successfully, don't resend." A **negative ack** (nack) says "I could not process this; resend it (perhaps later) or route it elsewhere" — the basis for retry and dead-letter handling. Some systems support **cumulative acks** ("I have processed everything up to offset N"), which are efficient but coarse — you cannot ack message 5 while still working on message 3. Others support **selective/individual acks**, which are more flexible but require the broker to track per-message state. And acks can be **auto** (the client library acks on your behalf, easy but dangerous if it acks before your processing completes) or **manual** (you ack explicitly after processing, safer). Understanding your broker's ack model — its timing, granularity, and auto/manual behavior — is a prerequisite to knowing what delivery semantic you actually have.

The interaction between cumulative acks and processing is a frequent source of subtle bugs, so it deserves a concrete warning. Cumulative acks are efficient because one ack covers a range, but they impose a constraint: you cannot acknowledge a *later* message while an *earlier* one is still unprocessed, because acking offset N implicitly claims everything up to N is done. If your consumer processes out of order (say, message 5 finishes before message 3), a cumulative ack of 5 would falsely claim 3 and 4 are complete, and a crash would then lose them. Cumulative acks therefore pair naturally with strictly *in-order* processing (as in a single sequential per-partition consumer), while out-of-order or parallel processing requires *individual* acks. Matching your ack granularity to your processing order is another instance of the recurring "ack must reflect what is actually done" principle.

### 1.6 Retries, duplicates, and the deduplication imperative

Because at-least-once is built on retries, and retries produce duplicates, **deduplication** — recognizing and discarding messages the consumer has already processed — is the essential companion to at-least-once. If at-least-once is the engine of reliable delivery, dedup is its brake: the engine ensures nothing is lost by resending, and the brake ensures those resends do no harm by catching duplicates. Neither works alone — at-least-once without dedup double-processes, and dedup without at-least-once has nothing to protect against — which is why they are always deployed together as a pair. Without dedup, at-least-once is a duplicate-generating machine pointed at your application state. With dedup, the duplicates are caught at the consumer's front door and the effect happens exactly once. Deduplication is thus the mechanism that converts at-least-once *delivery* into effectively-once *effect*, and it is worth understanding its strategies in detail because the right choice depends on your throughput, storage budget, and correctness requirements.

The foundational requirement for any dedup strategy is a **stable message identity**: every message must carry a unique ID that is the *same* across all copies of that message, including retries. This is exactly the idempotency key of file 01, generalized. The ID might be a UUID assigned by the producer at creation time (and reused on every resend), a natural business key (order ID, transaction ID), or a broker-assigned sequence number. What matters is that a duplicate of message *m* carries the *same* ID as the original *m*, so the consumer can recognize it. A message whose ID changes on each resend is undeduplicatable — a common and fatal design error, equivalent to generating a fresh idempotency key inside a retry loop.

Given stable IDs, the consumer maintains a record of processed IDs and checks each incoming message against it. The strategies differ in *how* they store and check that record. The simplest is an **in-memory set** of seen IDs — fast but lost on restart and unbounded in memory, so suitable only for short-lived or bounded-cardinality cases. A **durable dedup store** (a database table or key-value store keyed by message ID, ideally with a unique constraint) survives restarts and is the standard for correctness-critical work. A **bloom filter** trades a small false-positive rate (occasionally treating a new message as a duplicate) for enormous space savings, useful when the ID space is huge and rare false drops are acceptable. A **time-windowed dedup** (remember IDs only for the last N minutes/hours) bounds storage by exploiting the fact that duplicates almost always arrive close together in time — the same bargain Stripe makes with its 24-hour idempotency-key retention.

The deepest and most robust form of dedup fuses it with the effect itself: the **idempotent consumer** pattern (developed in §5) makes the *processing* naturally tolerant of duplicates, either by keying the effect on the message ID under a unique constraint (so a duplicate insert fails harmlessly) or by making the operation genuinely idempotent (setting a value rather than incrementing). This is superior to a separate dedup check because it closes the race window between "check if seen" and "record as seen" — a window where two concurrent duplicates can both pass the check. When dedup and effect are a single atomic operation, that race disappears. Recognizing when you can fuse them, versus when you need a separate dedup store, is a key design judgment this file aims to build.

### 1.7 The Two Generals' Problem and the roots of the impossibility

Some readers will want the theoretical justification for the impossibility claim rather than accepting it on authority, and this subsection provides it. Even if you are content to take the impossibility as given, the argument is worth understanding, because the *reason* exactly-once delivery fails — the sender's inescapable uncertainty about the last message — is the same reason that idempotency (not better delivery) is the right cure. Understanding the disease points directly at the medicine.

It is worth spending dedicated time on the **Two Generals' Problem**, because it is the theoretical bedrock beneath the impossibility of exactly-once delivery, and understanding it deeply immunizes you against a lifetime of "but surely if I just add one more ack..." reasoning. The setup: two generals must agree to attack simultaneously; they communicate only via messengers crossing hostile territory where messengers may be captured (messages may be lost). The question: can they reach *common knowledge* of the attack time — a state where A knows B will attack, and B knows A will attack, and A knows that B knows, and so on?

The answer is a provable *no*. Suppose some finite protocol achieved agreement. Consider the last messenger sent in the shortest such protocol. That messenger's message must be unnecessary — because it might be captured, and if the protocol only succeeds when it arrives, then the protocol fails when it is captured, contradicting "achieves agreement." So we can remove the last messenger and still have a working protocol — but now *its* last messenger is subject to the same argument. By induction, we can remove all messengers, leaving a protocol with no communication that somehow achieves agreement, which is absurd. Therefore no finite protocol achieves certain agreement over a lossy channel. The uncertainty about the *last* message can never be eliminated.

The connection to delivery semantics is direct. A sender wanting exactly-once delivery is in the generals' position: it wants to *know* that its message was delivered exactly once, which requires certainty that the message arrived and was processed — certainty it can only get from an ack, whose arrival it cannot be certain of, requiring an ack-of-ack, ad infinitum. The sender can never reach the certainty that would let it safely stop without either risking a loss (stop too early) or a duplicate (retry when the message actually arrived). This is why the *delivery* count can never be pinned to exactly one. The Two Generals' Problem is not a puzzle to be solved; it is a boundary to be respected, and every honest delivery-semantics design works *within* that boundary rather than pretending to transcend it.

The liberating consequence of accepting the impossibility is that it *redirects* your effort productively. Once you stop chasing exactly-once delivery, you channel that energy into the achievable goal: making duplicates harmless via idempotency and dedup. The generals cannot achieve common knowledge, but they *can* agree on a convention ("if in doubt, attack at the pre-arranged fallback time") that makes the residual uncertainty tolerable. Distributed systems do the analogous thing: they cannot achieve exactly-once delivery, but they *can* number messages and dedup, making the residual duplication tolerable. The impossibility result, properly understood, is not a counsel of despair but a signpost pointing to the right design.

### 1.7a The relationship to consensus and FLP

It is worth drawing the line from delivery semantics back to the impossibility results of Phase 4, because they are cousins. The FLP result says that in a fully asynchronous system with even one crash failure, no deterministic protocol can guarantee consensus (agreement) — it can guarantee safety but not liveness. The Two Generals' Problem says that over a lossy channel, no protocol can guarantee that both parties *know* a message was delivered. Both stem from the same root: the impossibility of distinguishing certain failure states (crashed vs. slow; message lost vs. ack lost) in an asynchronous, failure-prone system. Delivery semantics live in the same universe of impossibility, and the escape hatches are analogous — where consensus adds partial synchrony or randomization to sidestep FLP, delivery adds idempotency and dedup to sidestep the exactly-once impossibility.

This kinship is not merely academic. It explains why *total-order broadcast* (file 04) — the strongest delivery-and-ordering guarantee, where all recipients see the same messages in the same order — is *equivalent to consensus* and therefore carries consensus's cost and impossibility constraints. When you ask for the strongest delivery guarantee, you are asking for consensus, whether you realize it or not, and you inherit its price. Recognizing that the delivery-semantics ladder tops out at a consensus-equivalent rung is what lets you reason about the cost of your ordering and delivery requirements: weaker guarantees are cheap, but "everyone agrees on the exact sequence" is as expensive as agreement itself.

### 1.7b Idempotency in depth: what makes an operation safe to repeat

Since idempotency is the linchpin of effectively-once, it deserves a closer look at *what actually makes an operation idempotent*, because the property is subtler than "safe to retry." An operation is idempotent if applying it *n* times (for any *n* ≥ 1) yields the same state as applying it once. "Set balance to 100" is idempotent — setting it repeatedly leaves it at 100. "Add 100 to balance" is *not* — each application changes the state further. "Create a charge" is not idempotent by default (each creates a new charge) but *becomes* idempotent when keyed ("create a charge *with this key* unless one already exists"). The craft of building effectively-once systems is largely the craft of turning naturally non-idempotent operations into idempotent ones, usually by adding a key and a uniqueness check.

There are three broad strategies for achieving idempotency, and knowing which fits your effect is a key skill. First, *naturally idempotent operations*: express the effect as a set-to-value or an upsert rather than an increment, so repetition is harmless. Second, *dedup by key*: attach a stable ID and record processed IDs (the inbox pattern), skipping duplicates. Third, *conditional application*: make the effect conditional on the current state (compare-and-set, "apply only if version = N"), so a duplicate finds the condition no longer holds and safely does nothing. Payments and ledgers usually use the second (dedup by key under a unique constraint); state machines often use the third (version checks); simple caches use the first (set-to-value). Matching the strategy to the effect is how you achieve idempotency without over-engineering.

A crucial caveat: idempotency must account for *non-deterministic* inputs. If an effect depends on external state that changes over time — "apply today's exchange rate," "assign the next available ID from a shared counter" — then re-executing it may produce a *different* result even if dedup is working, because the external state moved. The fix is to capture the non-deterministic inputs *in the message itself* at creation time (embed the exchange rate, pre-assign the ID) so that a replay is fully deterministic. An operation that is "idempotent" only if the world holds still is not truly idempotent; genuine idempotency requires that every input the effect depends on is either stable or captured in the message.

### 1.8 Ordering guarantees and their interaction with delivery

Delivery semantics answer "how many times?"; **ordering guarantees** answer "in what order?" — and the two interact in ways that trip up the unwary. A channel might guarantee **no ordering** (messages may be delivered in any order), **FIFO/per-sender order** (messages from a single sender are delivered in the order sent), **partition/key order** (messages sharing a key are ordered relative to each other, common in Kafka), or **total order** (all messages delivered in the same order to all recipients — the strongest and most expensive, equivalent to consensus, as file 04 explores). Each stronger guarantee costs more and constrains throughput more, so systems offer a ladder of options rather than always providing the strongest.

The interaction with delivery semantics is subtle. Retries, which are the engine of at-least-once, *disrupt ordering*: if message 3 fails and is retried while messages 4 and 5 succeed, the consumer may see 4, 5, then 3 — out of order — even on a nominally FIFO channel. This is why "at-least-once *and* strictly ordered" is harder than either alone: to preserve order under retries, the system must block the whole stream behind a failing message (head-of-line blocking) or buffer and reorder at the consumer. Kafka resolves this by ordering *only within a partition* and requiring that a partition be consumed by one consumer at a time in offset order, which preserves order at the cost of limiting parallelism per partition — a trade-off file 03 examines in detail.

Deduplication also interacts with ordering. If you dedup by remembering "the last ID I processed," you implicitly assume ordered delivery; an out-of-order duplicate of an *old* message would be wrongly processed if your dedup only remembers recent IDs in strict sequence. Robust dedup that tolerates reordering must remember a *set* of processed IDs (or a high-water mark plus a set of exceptions), not just the latest. This is why understanding your channel's ordering guarantee is a prerequisite to designing correct dedup: the two mechanisms must be compatible. A dedup strategy that works under FIFO may silently fail under unordered delivery.

Finally, ordering guarantees are often *scoped*, and misreading the scope is a classic bug (echoing file 01's "send-order ≠ process-order"). "Ordered" almost always means ordered *within some scope* — per sender, per partition, per key — not globally. Two messages sent to different partitions have *no* ordering relationship, even in a system that advertises "ordered delivery." Designing your partition/key strategy so that messages which *must* be ordered land in the *same* ordering scope (e.g., all events for one account share an account-ID key) is the practical craft of getting ordering right. We will return to this repeatedly, because "assumed global ordering from a scoped guarantee" is one of the most common and damaging misconceptions in messaging.

The practical craft here is choosing the ordering scope to be *exactly as wide as correctness requires and no wider*. If events for one account must be ordered relative to each other but not relative to other accounts' events, key by account ID — then each account's events are ordered while different accounts proceed in parallel. Keying too coarsely (by region, say) needlessly serializes unrelated events and caps throughput; keying too finely (by individual event) provides no ordering at all. The key selection is thus a direct lever on the ordering-versus-parallelism trade-off, and getting it right is one of the highest-leverage decisions in designing a streaming consumer — a theme file 03 develops in depth around Kafka partitions.

### 1.9 The dual-write problem and why it motivates the outbox

A pattern that will motivate the outbox (§5) deserves early framing: the **dual-write problem**. Many operations must do *two* things atomically — update the database *and* publish a message — but the database and the message broker are *separate systems* with no shared transaction. Consider "place an order": you must (a) insert the order row and (b) publish an `OrderPlaced` event so downstream services react. If you do (a) then (b) and crash in between, the order exists but no event was published — downstream never learns of it. If you do (b) then (a) and crash in between, the event was published but the order does not exist — downstream reacts to a phantom order. There is no ordering of the two writes that is crash-safe, because they are not atomic across the two systems.

This is genuinely hard, and it is a direct consequence of the delivery-semantics reality: you cannot get an atomic "write-and-publish" across a database and a broker any more than you can get exactly-once delivery, and for related reasons. Naive solutions all fail. "Publish in the same code path and hope" fails on crashes. "Use a distributed transaction (2PC) across DB and broker" is possible but heavyweight, poorly supported, and introduces its own availability problems (a blocked coordinator can stall both systems). "Publish first, then write" and "write first, then publish" each have a crash window as shown. The dual-write problem is a small, concrete instance of the broader truth that atomicity across independent systems is expensive and often impossible.

The **outbox pattern** (developed fully in §5) is the standard, elegant resolution: instead of writing to two systems, write to *one* — the database — *twice within a single local transaction*. You insert the order row *and* insert a row into an `outbox` table describing the event to publish, both in one atomic DB transaction. Now either both writes commit or neither does; there is no crash window. A separate process then reads the outbox table and publishes the events to the broker (with at-least-once retries and dedup downstream). The outbox converts the impossible cross-system atomic write into a possible single-system atomic write plus a reliable relay. It is one of the most important patterns in all of distributed systems, and it exists precisely because the delivery-semantics impossibilities force a cleverer approach than "just write to both."

The mirror-image pattern on the consuming side is the **inbox** (or idempotent-consumer) pattern: before processing a message, the consumer records the message's ID in an `inbox` table *in the same transaction* as the effect, using a unique constraint so a duplicate is rejected atomically. This closes the dedup race window (§1.6) by fusing the dedup check and the effect into one transaction. Together, outbox (reliable, atomic publishing) and inbox (atomic, dedup-safe consuming) form the canonical end-to-end effectively-once pipeline: at-least-once delivery in the middle, atomic idempotency at both ends. Much of §5 is devoted to implementing exactly this.

There is a beautiful symmetry between the outbox and the inbox that is worth savoring, because it reveals a deep unity. Both patterns solve a "two things that must be atomic but live in different systems" problem by *collapsing one of the two into the database transaction*. The outbox collapses "publish an event" into "write an outbox row," making it atomic with the state change. The inbox collapses "record that I processed this" into "write an inbox row," making it atomic with the effect. In both cases, the trick is the same: replace a cross-system atomic operation (impossible) with a single-system atomic operation (a database transaction) plus an asynchronous, at-least-once bridge whose duplicates are tolerated because the *other* end deduplicates. Outbox and inbox are two applications of one idea, and seeing them as such makes both easier to remember and easier to apply correctly.

---

## 2. Why does it matter?

If §1 answered "what is it," this section answers "why the stakes are so high." Delivery semantics determine whether your system loses data, double-processes it, or gets it exactly right — and these are not abstract concerns but the difference between a correct ledger and a corrupt one, a charged customer and a double-charged one. The reasons cluster around correctness, cost, and the ability to reason about your system at all.

A theme unifies the reasons below: delivery semantics are the layer at which *money-losing bugs* live. Loss and duplication are not cosmetic — in payments they are literal financial errors, in commerce they are unfulfilled or double-fulfilled orders, in ledgers they are corruption of the source of truth. Unlike a UI glitch that annoys a user, a delivery-semantics bug can cost real money, breach compliance, and be legally actionable. This raises the stakes of getting the semantics right from "good engineering" to "business-critical," which is why mature organizations treat delivery-semantics review as seriously as they treat security review.

### 2.1 It determines whether you lose data

The most basic reason delivery semantics matter is that the wrong choice loses data silently. Choose at-most-once for an order pipeline and, under production network stress, some orders simply vanish — no error, no log, just a customer whose purchase never happened. Because loss under at-most-once is invisible in testing (where nothing is lost) and only manifests under failure, teams routinely ship at-most-once by accident (e.g., by acking too early) and discover the data loss months later through customer complaints. Understanding delivery semantics is what lets you *choose* at-least-once deliberately for anything that must not be lost, rather than backing into at-most-once unknowingly.

The insidious quality of silent loss is that it undermines *trust in the data itself*. Once you discover that some orders vanished, you can no longer be sure *which* orders are real, and reconstructing the truth may be impossible if the source messages are gone. Unlike a duplicate (which you can detect and remove because the duplicated data is present), a loss leaves *no trace* to recover from — the message and everything about it are simply absent. This asymmetry is why the guiding principle of this file is "prefer a safe duplicate over an unsafe loss": duplicates are recoverable, losses often are not. Choosing at-least-once for anything that matters is, at root, choosing recoverable duplicates over irrecoverable losses.

### 2.2 It determines whether you double-process

The mirror danger is duplication. Choose at-least-once (correctly, for reliability) but forget that duplicates are guaranteed, and you double-charge cards, double-ship orders, double-apply ledger entries. Because at-least-once *will* produce duplicates eventually, a non-idempotent consumer is not merely at risk but *certain* to misbehave. The financial and reputational cost of double-processing in payments, billing, and commerce is enormous, and it is entirely preventable by pairing at-least-once with idempotent, deduplicating consumers. Delivery-semantics literacy is what turns "we got duplicates and it was a disaster" into "we expected duplicates and made them harmless."

The word "certain" in the previous paragraph is deliberate and worth dwelling on. A non-idempotent consumer under at-least-once is not a *risk* that might materialize; it is a *bug that will definitely fire* given enough traffic and time, because at-least-once *guarantees* that ack-loss redeliveries occur. This reframes the mental model: you are not deciding whether to "handle the edge case" of duplicates; you are deciding whether to fix a *known, guaranteed* defect. Framed that way, skipping idempotency is not a pragmatic shortcut but shipping a bug you have been told exists. The only question is when it fires, and at scale the answer is "soon and repeatedly."

### 2.3 It is the foundation of exactly-once claims you can trust

Vendors and frameworks constantly advertise "exactly-once." Without understanding the delivery/effect distinction, you cannot evaluate these claims — you cannot tell whether "exactly-once" means genuine end-to-end effect safety (rare, and usually requiring your cooperation) or a narrower within-system guarantee that evaporates the moment your consumer calls an external API. Delivery-semantics literacy lets you ask the right question — "exactly-once *effect*, and across which boundary, and what do *I* have to do?" — and thereby avoid building on a guarantee that does not extend as far as you assumed.

This matters commercially as well as technically, because "exactly-once" is a powerful marketing phrase that influences architecture decisions and vendor selection. A team that believes a broker delivers true exactly-once may skip building idempotent consumers, saving effort in the short term and shipping a latent double-processing bug for the long term. The literacy to decode the claim — to recognize that it means effectively-once within a bounded scope and still requires your idempotency at external boundaries — is what prevents a marketing phrase from steering you into an incorrect design. In a domain with a genuine impossibility result at its heart, healthy skepticism of unqualified guarantee claims is not cynicism but competence.

The practical value here is a kind of marketing immunity. Once you know that exactly-once *delivery* is impossible, any unqualified "exactly-once delivery" claim reads as a red flag that the vendor is either imprecise or overselling. The trustworthy vendors — and the case studies below feature several — are precisely the ones who *qualify* their claims: "exactly-once within Kafka," "exactly-once within a 5-minute window," "at-least-once, use idempotent consumers." Learning to hear the qualification (or notice its absence) turns you from a consumer who can be misled into an evaluator who can assess. This is not cynicism; it is the appropriate calibration for a domain with a genuine impossibility result at its center.

### 2.4 It governs the cost and throughput of your system

Stronger guarantees cost more. At-most-once is cheapest (no acks, no retries, no dedup state). At-least-once costs acks and retries and dedup storage. Effectively-once adds atomic idempotency machinery (outbox/inbox transactions). Total ordering costs the most (serialization, reduced parallelism). Choosing a stronger guarantee than you need wastes throughput and money; choosing a weaker one than you need loses data or duplicates. Delivery-semantics literacy is what lets you match the guarantee to the requirement per message type — best-effort metrics on the cheap at-most-once path, payments on the expensive effectively-once path — rather than paying for the strongest everywhere or risking the weakest.

The cost is not only compute and storage but also *latency and throughput*. Acknowledgement round trips add latency; atomic dedup transactions add per-message overhead; strict ordering serializes processing and caps parallelism at the number of partitions. A system that mandates effectively-once with strict global ordering for *every* message will be dramatically slower and more expensive than one that reserves that treatment for the messages that genuinely need it. This is why the segregation of message types by guarantee (§9.7) is not just tidy but economically significant: it lets the bulk of high-volume, loss-tolerant traffic flow cheaply while the small fraction of high-stakes traffic pays for the strong guarantees it requires.

### 2.5 It enables reasoning about correctness under failure

The whole value of a *formal* delivery semantic is that it lets you reason about your system's behavior under failure *before* the failure happens. "This channel is at-least-once, so my consumer must be idempotent" is a chain of reasoning that catches bugs at design time. Without the vocabulary, you cannot make these arguments; you can only test the happy path and hope. Delivery semantics are, in effect, a *proof system* for message-handling correctness: state the semantic, state the consumer's requirements, and check they match. Systems designed this way are robust; systems designed by hope are not.

This design-time reasoning matters especially because delivery-semantics failures are so hard to catch at *test* time. A duplicate only appears when an ack is lost; a loss only appears when a crash lands in a specific window; a reordering only appears under specific timing. Ordinary tests, which run on a reliable local network with no crashes, exercise none of these — so a delivery-semantics bug can pass every test and still be certain to fire in production. The only reliable defenses are (a) *reasoning* about failure at design time using the formal semantics, and (b) *deterministic fault-injection testing* that deliberately drops, duplicates, and reorders messages (per the repo's simulation conventions). Delivery-semantics literacy enables both: it gives you the vocabulary to reason and the failure catalogue to inject.

### 2.6 It is where the outbox/inbox patterns become necessary

The dual-write problem (§1.9) is ubiquitous — nearly every service that both stores data and emits events faces it — and its resolution (outbox/inbox) is one of the highest-value patterns in distributed systems. But you cannot even *see* the dual-write problem, let alone solve it, without understanding that cross-system atomic delivery is impossible and that at-least-once plus idempotency is the achievable alternative. Delivery-semantics literacy is what surfaces the dual-write bug (which otherwise lurks silently) and points to the outbox as the fix. Teams that lack this literacy ship dual-write bugs constantly and debug them painfully; teams that have it reach for the outbox reflexively.

What makes the dual-write bug especially treacherous is that the naive code *looks obviously correct*: "save the order, then publish the event" reads like a sensible two-step procedure, and it works in every test and in the vast majority of production runs. Only the rare crash *between* the two steps reveals the flaw, and by then the database and the event stream have silently diverged. Because the failure is rare and silent, teams often ship the naive dual-write, observe it "working" for months, and only discover the divergence when a downstream system's state stops matching the source of truth — at which point the root cause is buried under months of accumulated drift. Recognizing the dual-write anti-pattern *on sight*, before it ships, is one of the most valuable pattern-recognition skills delivery-semantics literacy provides.

### 2.7 It underpins event-driven architecture and streaming

Modern architectures increasingly communicate through events and streams (file 03), and every such system rests on delivery semantics. Event sourcing, CQRS, sagas, and change-data-capture pipelines all assume at-least-once delivery with idempotent, often replayable, consumers. Getting the semantics wrong here does not cause a local bug — it corrupts the *entire event history* that the architecture depends on, a far more expensive failure. As systems shift from synchronous RPC toward asynchronous events, delivery-semantics literacy shifts from useful to essential.

The stakes rise with the architecture's reliance on the event stream as a *source of truth* rather than a mere notification channel. When events are just notifications ("hey, something happened, go check"), a lost or duplicated event is annoying but recoverable — the consumer can re-query the authoritative state. But when the event stream *is* the authoritative record (event sourcing) or drives derived state that is never re-derived from elsewhere (CQRS projections), a delivery-semantics error corrupts the truth itself, with no authoritative source to reconcile against. This is why event-driven architectures demand *stricter* delivery-semantics discipline than request/response systems: the blast radius of a delivery bug is the correctness of the entire system's state, not a single transient response. The more your architecture leans on events, the more this file's discipline becomes non-negotiable.

### 2.8 It is the substrate under replication and consensus

Even the strong-consistency mechanisms of earlier phases rest on delivery semantics. A quorum write (Phase 3) is "deliver this write to enough replicas and collect their acks" — at-least-once delivery with a quorum acknowledgement rule. A Raft `AppendEntries` (Phase 4) is a retried, acked, deduplicated message. Total-order broadcast (file 04) is the strongest delivery-and-ordering guarantee, equivalent to consensus. Seeing replication and consensus as *applications of delivery semantics* unifies large swaths of the curriculum and reveals that the humble ack-and-retry loop is the atom from which even the most sophisticated agreement protocols are built.

This unification is not just intellectually satisfying; it is practically useful, because the delivery-semantics disciplines transfer directly to those higher-level protocols. Raft's `AppendEntries`, for instance, must be idempotent — a follower that receives the same entries twice (because the leader retried after a lost ack) must not append them twice, which Raft guarantees through its log-index and term checks (a form of sequence-based dedup, exactly §5.10's pattern). A quorum write must tolerate a replica acking a write it already applied. Recognizing these as delivery-semantics problems means you already know how they must be solved — stable identity, idempotent application, ack-after-durable — rather than treating each protocol's version as a novel invention. The ack-and-retry loop with idempotent processing is genuinely the universal atom, and seeing it everywhere accelerates learning every protocol built on it.

---

## 3. What happens without it?

The value of delivery-semantics discipline is clearest in its absence. This section catalogues the concrete disasters that follow from ignoring or misunderstanding delivery guarantees. As with file 01, notice that nearly every failure is *silent* — a wrong result, not a crash — which is what makes delivery-semantics bugs so expensive.

There is a common structure to every disaster below, and recognizing it is the point. Each one is a *mismatch* between the delivery semantic the system actually provides and the assumption the code makes about it. Accidental at-most-once (code assumes reliability, gets loss). At-least-once without idempotency (code assumes single delivery, gets duplicates). Assumed global ordering (code assumes total order, gets scoped order). In every case the semantic and the assumption disagree, and the gap is where the bug lives. The remedy is always to *make the assumption explicit and verify it matches the actual semantic* — which is exactly what delivery-semantics literacy enables.

### 3.1 The vanished order (accidental at-most-once)

A team builds an order pipeline where the consumer acks the message *before* processing it (or uses auto-ack). Under normal conditions everything works. Then a consumer crashes just after acking and before persisting the order. The broker, having seen the ack, deletes the message and never redelivers. The order is gone — no error, no trace, just a customer whose purchase silently evaporated. The team *thought* they had reliable delivery because they were "using a queue," but by acking too early they had accidentally chosen at-most-once. This is one of the most common delivery-semantics bugs, and it is invisible until a crash happens to land in the fatal window.

What makes this the archetypal delivery-semantics disaster is that *every layer looked correct*. The queue was reliable. The consumer handled errors. The code compiled and passed tests. The only flaw was a single design decision — when to ack — made without understanding that it *is* the delivery semantic. The fix is trivial once you see it (ack after durable processing) but invisible if you do not have the vocabulary to ask the question. This is why "when does this ack?" is the first question to ask of any consumer, and why so much of this file is devoted to making that question feel natural.

### 3.2 The double charge (at-least-once without idempotency)

A team correctly uses at-least-once for payments — retry until acked — but the consumer is not idempotent: it charges the card on every delivery. A lost ack causes a redelivery, and the customer is charged twice. Because at-least-once *guarantees* occasional duplicates, this is not a rare edge case but a certainty over time. The team experiences a stream of double-charge complaints and cannot understand why, because in testing (no lost acks) it never happened. The root cause is the failure to pair at-least-once delivery with idempotent processing — the single most important rule in this file, violated.

The diagnostic difficulty compounds the damage. Because the double-charge only occurs on the rare lost-ack path, it is *intermittent and unreproducible* — the team cannot make it happen on demand, so they cannot easily debug it, and it may take weeks of scattered complaints before the pattern is even recognized as systematic rather than random. Meanwhile every occurrence is a real customer charged real money twice. The lesson is stark: the correct pairing (at-least-once + idempotency) must be in place *from the start*, because retrofitting it after duplicates begin appearing means both fixing the code *and* reconciling the duplicate charges already made. Prevention is cheap; cleanup is expensive and reputation-damaging.

### 3.3 The phantom event (dual-write crash)

A service writes an order to its database and then publishes an `OrderPlaced` event to a broker, in two separate steps. It crashes between the two. Depending on the order, either the order exists with no event (downstream never reacts, the order is stuck) or — if publish came first — an event exists for an order that was never persisted (downstream reacts to a phantom). Either way, the database and the event stream have diverged, and no amount of retrying fixes it because the crash already committed the inconsistency. This is the dual-write problem manifesting as data corruption, and it happens constantly in systems that publish events without the outbox pattern.

The divergence is *permanent* and *silent*, which is what makes it so damaging. Unlike a transient error that a retry heals, the crash has already committed one write and skipped the other; there is no in-flight operation to retry, only two systems that now disagree forever. And because each system is internally consistent (the database has a valid order; the broker has a valid event), nothing looks wrong from either side — the inconsistency is only visible by *comparing* the two, which nobody does until a downstream discrepancy forces an investigation. Systems accumulate these silent divergences one rare crash at a time, and by the time the drift is noticed, reconstructing which orders lack events (or vice versa) across months of history is a painful forensic exercise. The outbox prevents the divergence from ever occurring, which is far cheaper than detecting and repairing it after the fact.

### 3.4 The dedup race (non-atomic check-then-act)

A team adds deduplication: before processing, check whether the message ID is in a "seen" set; if not, process it and add it to the set. This works until two duplicates arrive *concurrently*. Both check the set (neither is there yet), both pass, both process, both add to the set — a double effect despite the dedup. The check-then-act was not atomic, and the race window between "check" and "record" let two copies through. This subtle bug is invisible under sequential testing and manifests only under concurrent redelivery, which is exactly when it hurts. The fix — fusing dedup and effect into one atomic transaction (the inbox pattern) — requires understanding *why* the naive check-then-act is unsafe.

The especially frustrating aspect of this bug is that the team *did the right thing* by adding dedup — they just did it in a subtly racy way. It is not a case of ignoring duplicates; it is a case of an *incorrect* dedup implementation that works in every sequential test and fails only under the concurrent redelivery that at-least-once eventually produces. This is why "we added deduplication" is not the same as "we are safe from duplicates" — the *how* matters enormously, and only the atomic (unique-constraint / inbox) approach is actually race-free. A team that adds naive check-then-act dedup and declares victory has a latent double-processing bug that will fire precisely when concurrent duplicates arrive, which at scale is inevitable.

### 3.5 The reordering corruption (assumed ordering)

A team assumes messages arrive in send order because "the queue is FIFO." But retries reorder them: a failed-and-retried message 3 arrives after 4 and 5. The consumer, applying order-sensitive operations (create account, then deposit), processes the deposit before the account exists and either errors or silently corrupts state. The FIFO guarantee was real but *scoped* (per sender, or violated by retries), and the team's assumption of strict global order was false. This is file 01's send-order-≠-process-order, now in the delivery-semantics domain, and it stems from not knowing the *precise* ordering guarantee — including how retries affect it.

The interaction between retries and ordering is the subtle part that catches even careful engineers. A channel may genuinely be FIFO *for messages that succeed on the first try*, but the moment a message fails and is redelivered later, it arrives *after* messages that were sent after it — reordering, introduced by the very retry mechanism that provides at-least-once. So "FIFO" and "at-least-once" are in tension: preserving strict order under retries requires either blocking the whole stream behind a failing message (head-of-line blocking, hurting throughput) or having the consumer detect and handle out-of-order arrival (via per-key sequence numbers, §5.10). A team that assumes FIFO gives them free ordering, without accounting for how retries disturb it, has a latent ordering bug that fires exactly when a message needs to be retried — under stress, when order errors are most damaging.

### 3.6 The poison message that stops everything

A malformed or unprocessable message ("poison message") arrives. The consumer tries to process it, fails, and — under at-least-once — the message is redelivered. The consumer tries again, fails again, redelivered again, forever. Because the consumer processes in order and this message never succeeds, it blocks *every message behind it*: the entire queue stalls on one bad message. Throughput drops to zero, and the system appears hung. The missing mechanism is a **dead-letter queue (DLQ)**: after N failed attempts, route the poison message aside so the rest can proceed. Without DLQ handling — a delivery-semantics concern — one bad message becomes a total outage.

The cruel irony of this failure is that the *reliability* mechanism causes the *outage*. At-least-once redelivery, whose purpose is to ensure no message is lost, is exactly what makes the poison message loop forever and stall the queue. Reliability and availability trade off here: the very persistence that protects against loss becomes a liability when a message can never succeed. The DLQ resolves the tension by adding a third state — "tried hard, giving up on the main path, preserving the message elsewhere" — that neither loses the message nor lets it block progress. Understanding this tension is what makes the DLQ feel necessary rather than optional; without it, at-least-once turns a single bad message into a system-wide halt.

### 3.7 The unbounded retry storm

A downstream dependency slows or fails, so messages cannot be processed and are redelivered under at-least-once. The consumer retries immediately and without limit, and — with many consumers — floods the struggling dependency with retries, amplifying the outage (the retry storm of file 01, now driven by redelivery). Because retries lack backoff and jitter, the redelivery mechanism that was meant to provide reliability instead sustains the failure. The fix — bounded retries with exponential backoff and jitter, then DLQ — is delivery-semantics hygiene that the naive "just redeliver" approach omits.

Note the recurring pattern, seen also in §3.6: the *reliability* mechanism (at-least-once redelivery) becomes the *cause* of the outage when applied without discipline. Redelivery is supposed to heal transient failures, but redelivery *without backoff* turns a struggling dependency's brief slowdown into a self-sustaining flood that prevents recovery. This is the "metastable failure" mode — a system that, once tipped into overload, stays there because its own retry traffic keeps it overloaded. The discipline that prevents it is exactly file 01's: exponential backoff spreads retries out over time, jitter desynchronizes them across consumers, and bounded attempts plus a DLQ ensure a permanently-failing message eventually stops being retried. Reliability mechanisms need politeness, or they become their own denial-of-service.

### 3.8 The false exactly-once trust

A team adopts a broker advertising "exactly-once" and, trusting it, writes non-idempotent consumers that call an external payment API on each message. But the broker's "exactly-once" applies only *within* its own boundaries; the external API call is outside them. On a consumer crash-and-redeliver, the payment API is called twice — a double charge — despite the "exactly-once" label. The team trusted a guarantee that did not extend to their actual side effect. Understanding that exactly-once *effect* must be enforced *at every boundary the effect crosses*, and is not a magic property of a broker, is what prevents this expensive mistake.

The mental error here is treating "exactly-once" as a *property of the system* rather than a *property of a specific boundary*. Guarantees do not radiate outward from a broker to cover whatever the consumer happens to do; they stop at the broker's edge. Every time an effect crosses a new boundary — into a database, out to a third-party API, over to another service — the exactly-once guarantee must be *re-established* at that boundary, typically with an idempotency key the receiving side honors. A useful habit is to draw the boundaries your effect crosses and ask, at each one, "what makes this idempotent here?" Any boundary without an answer is a place duplicates can slip through, regardless of what the broker in the middle promises.

This "draw the boundaries" habit is genuinely diagnostic. Take a message flow and sketch every system its processing touches: the broker, the local database, an external payment API, a downstream notification service. Then, at each arrow between systems, write what enforces idempotency there — a producer sequence number here, a unique constraint there, an idempotency key on the external call. The arrows you cannot annotate are your vulnerabilities: boundaries the broker's guarantee does not cover and you have not covered yourself. This exercise turns the abstract "exactly-once is scoped" warning into a concrete audit you can perform on any real system, and it reliably surfaces the exact places where duplicates would cause damage.

### 3.9 The dedup store that grew without bound

A team implements durable dedup by storing every processed message ID forever, in a table that only grows. Over months the dedup table balloons to billions of rows, dedup lookups slow to a crawl, storage costs mount, and eventually the table becomes an operational liability larger than the system it protects. The missing concept is *bounded* dedup — time-windowed retention exploiting the fact that duplicates arrive close together in time. Without it, the dedup mechanism that ensures correctness becomes a scalability disaster of its own.

This is a reminder that *correctness mechanisms have operational costs* that must themselves be bounded. It is not enough for dedup to be correct; it must also be *sustainable* at the scale and duration the system runs. The insight that makes bounded dedup safe is that duplicates arrive within a short window (seconds to minutes, occasionally hours) because retries and redeliveries happen quickly — so remembering IDs for, say, 24 hours covers essentially every real duplicate while keeping the store small. Pairing a bounded time-windowed store with a permanent business-level unique constraint for the rare, high-stakes case gives both sustainability and correctness. The general principle: whenever you add unbounded state to ensure correctness, ask how it stays bounded, or it will eventually become the problem.

### 3.10 The lost work behind an early ack in a batch

A consumer reads a batch of ten messages, acks the whole batch up front (cumulative ack), then processes them one by one. It crashes after processing three. The broker, having seen the cumulative ack, redelivers none of the ten — so seven messages of work are lost. The mismatch between the coarse cumulative ack and the fine-grained processing produced silent loss. This is a subtle interaction between ack granularity and processing granularity, and avoiding it requires understanding exactly what your ack means and when to send it — core delivery-semantics knowledge.

The general principle this exposes is that *ack granularity must match processing granularity*. If you process messages individually, ack them individually (after each one's durable effect). If you process a batch atomically (all-or-nothing in one transaction), a single ack of the batch after that transaction is correct. The bug arises from *mixing* granularities — a coarse batch ack over fine per-message processing — because the ack then claims completion of work that has not yet happened. Whenever you use cumulative or batch acks, verify that everything the ack covers is *durably done before the ack is sent*; otherwise the gap between "acked" and "actually processed" is exactly a window for silent loss. This is the same ack-after-durable-processing rule, applied carefully to the batch case where the "processing" is the whole batch, not one message.

---

## 4. Side-by-side comparison

The tables below compress the core decisions into scannable form. Read each as a decision aid: given a concrete requirement, the table narrows your options and the prose explains which difference should drive the choice.

A framing to carry through all the tables: almost every row represents a *trade-off*, not a strict ranking. Stronger delivery guarantees cost more; stronger ordering costs more and limits parallelism; atomic dedup costs a transaction. There is no universally "best" choice — only the choice that matches a given message's value and a given workload's throughput needs. The tables make the axes of each trade-off explicit so you can weigh them deliberately rather than defaulting to whatever you used last time or reaching reflexively for the strongest (and most expensive) guarantee everywhere.

### 4.1 The three delivery semantics

| Property | At-most-once | At-least-once | Exactly-once (effect) |
|---|---|---|---|
| Loss possible? | Yes | No | No |
| Duplicates possible (delivery)? | No | Yes | Yes (rendered harmless) |
| Duplicate *effect*? | No | Yes (unless idempotent) | No |
| Mechanism | Fire and forget | Retry until acked | At-least-once + idempotent dedup |
| Ack timing | Before processing (or none) | After processing | After processing + atomic dedup |
| Cost | Cheapest | Moderate | Highest |
| Use for | Metrics, telemetry | Most systems | Payments, ledgers |

The most important row is "Duplicate *effect*." At-most-once and effectively-once both avoid duplicate effects, but for opposite reasons — at-most-once by never retrying (accepting loss), effectively-once by deduplicating (accepting delivery duplicates but neutralizing them). At-least-once *alone* is the only column with a duplicate effect, which is why it is never used bare for anything that matters; it is always paired with idempotency to become the effectively-once column. Reading the table this way shows that the real choice is between two safe options — at-most-once (accept loss) and effectively-once (pay for dedup) — with at-least-once being a building block, not a destination.

Reading the "Ack timing" row against the "Cost" row reveals the fundamental trade the table encodes: you pay (in acks, retries, dedup state, and atomic-transaction complexity) to move rightward toward stronger guarantees. The engineering judgment is to buy exactly as much guarantee as the message's value warrants — no more, no less. A metrics sample does not deserve the cost of effectively-once; a ledger entry cannot survive with anything less. Because the same system usually carries messages of *different* value, the mature approach is to run *multiple* paths at different points on this table, routing each message type to the column its correctness requirement demands. One-size-fits-all is almost always either wasteful or unsafe.

### 4.2 Ack timing and its consequence

| Ack timing | Crash window | Resulting semantic | Data risk |
|---|---|---|---|
| No ack (fire-and-forget) | N/A | At-most-once | Loss |
| Ack before processing | After ack, before work | At-most-once | Loss |
| Ack after in-memory processing | After work, before persist | At-most-once-ish | Loss on crash |
| Ack after durable processing | After persist, before ack | At-least-once | Duplicate (safe if idempotent) |

This table makes vivid that *ack timing is delivery semantics*. The line between at-most-once and at-least-once is drawn exactly at "do you ack before or after durably processing?" The safe choice is always the bottom row: ack only after the effect is durably recorded, accepting the resulting duplicates and neutralizing them with idempotency. Every row above the bottom risks loss, and the third row (ack after in-memory but before durable persistence) is a particularly seductive trap because it *looks* like ack-after-processing but still loses work on a crash before the flush to disk.

### 4.3 Deduplication strategies

| Strategy | Storage | Survives restart? | Handles reorder? | Best for |
|---|---|---|---|---|
| In-memory set | RAM, unbounded | No | Yes (set) | Short-lived, bounded cardinality |
| Durable key/value + unique constraint | Disk | Yes | Yes | Correctness-critical work |
| Time-windowed store | Bounded disk/RAM | Yes | Yes (within window) | High volume, close-in-time dups |
| Bloom filter | Small, fixed | Configurable | Yes | Huge ID space, rare false drops OK |
| Idempotent effect (inbox) | Part of effect txn | Yes | Yes | End-to-end effectively-once |

The decision axis is usually *correctness requirement versus storage budget*. For payments, use a durable store with a unique constraint (or the inbox pattern) — correctness dominates. For high-volume streams where duplicates arrive close together, a time-windowed store bounds cost while covering the realistic cases. A bloom filter is a specialized tool for enormous ID spaces where a rare false "already seen" (dropping a genuinely new message) is tolerable. The inbox pattern is the gold standard because it fuses dedup with the effect atomically, eliminating the check-then-act race that plagues separate dedup stores.

### 4.4 Outbox vs. dual-write vs. distributed transaction

| Approach | Atomic? | Crash-safe? | Complexity | Availability |
|---|---|---|---|---|
| Naive dual-write (DB then publish) | No | No | Low | High |
| Distributed transaction (2PC) | Yes | Yes | High | Low (coordinator blocks) |
| Outbox pattern | Yes (single DB txn) | Yes | Moderate | High |
| Publish-then-write | No | No | Low | High |

The outbox pattern wins because it achieves atomicity and crash-safety *without* the availability cost of 2PC. Naive dual-write and publish-then-write are simple but broken (crash windows). 2PC is correct but couples the DB and broker into a single failure domain where a blocked coordinator can stall both — an availability disaster in practice, which is why 2PC across a DB and a message broker is rarely used. The outbox sidesteps the whole problem by turning the cross-system write into a single-system atomic write plus an asynchronous relay, keeping both correctness and availability.

### 4.5 Ordering guarantees

| Guarantee | Scope | Cost | Preserved under retry? | Example |
|---|---|---|---|---|
| None | — | Cheapest | N/A | Best-effort fan-out |
| FIFO / per-sender | One sender | Low | Only if head-of-line blocking | TCP-backed point-to-point |
| Partition / key order | One key/partition | Moderate | Yes, within partition | Kafka partitions |
| Total (atomic) | All recipients | Highest (consensus) | Yes | Atomic broadcast (file 04) |

The key insight is that ordering is almost always *scoped*, and stronger/wider scopes cost more. Per-key ordering (Kafka's model) is the pragmatic sweet spot: cheap enough to scale, strong enough to order all events for a given entity, as long as you choose the key so that things-that-must-be-ordered share it. Total order is consensus-priced and reserved for cases that genuinely need every node to agree on one global sequence. Reading this ladder alongside the delivery table shows why "at-least-once + per-key order + idempotent consumer" is the workhorse combination of modern streaming systems.

### 4.6 Broker delivery models (real systems)

| System | Default delivery | Ordering | Exactly-once support |
|---|---|---|---|
| RabbitMQ | At-least-once (manual ack) | Per-queue FIFO (roughly) | Via idempotent consumers |
| Apache Kafka | At-least-once | Per-partition | Transactions + idempotent producer (within Kafka) |
| AWS SQS (standard) | At-least-once | None | Via dedup / idempotency |
| AWS SQS (FIFO) | Exactly-once *within window* | Per-group FIFO | Content-based dedup (5-min window) |
| Google Pub/Sub | At-least-once | None (best-effort) | Via idempotent consumers |

This table is a reality check against marketing. Almost every system defaults to at-least-once, and their "exactly-once" features are scoped (Kafka: within Kafka; SQS FIFO: within a 5-minute dedup window) and usually still require idempotent consumers for effects that leave the system. The practical takeaway: whatever broker you use, assume at-least-once and make your consumers idempotent; treat any "exactly-once" feature as a helpful optimization, not a license to skip idempotency. This is the single most important operational lesson of the whole file.

---

## 5. How it works — step by step

This section builds the machinery of reliable delivery from the ground up: at-least-once sending, ack timing, dedup, the idempotent consumer, and finally the transactional outbox and inbox that give end-to-end effectively-once. For each snippet, predict the failure modes before reading the prose. The code favors Go (primary) and pseudocode for protocols, follows the repo's conventions (bounded work, context deadlines, wrapped errors, no unsynchronized shared state), and is written to be reasoned about under crash and duplicate scenarios.

A reading strategy that pays off: for each snippet, do not just ask "what does this do on the happy path?" but "where can a crash land, and is the resulting state safe?" Mentally place a crash marker at each line and trace the consequence — does the message get lost, duplicated, or safely redelivered? This is the essential skill of delivery-semantics engineering, and the snippets are constructed so that the *safe* designs put every crash window on the redelivery side and the *unsafe* designs put a window on the loss side. Training your eye to spot which side a crash falls on is the whole game.

A meta-point before the code: notice the progression from *unsafe* to *safe*. We start with a naive sender that loses messages, add retries to reach at-least-once, discover duplicates, add dedup to neutralize them, discover the check-then-act race, and finally fuse dedup with the effect atomically to close it. This mirrors the real evolution of a team's reliability posture, and each step exists to fix a specific failure the previous step left open. Read them in order.

### 5.1 The naive sender (accidental at-most-once)

The simplest possible send is fire-and-forget, and it is at-most-once whether you intend it or not. We begin here deliberately, with the *unsafe* baseline, because seeing exactly how the naive approach loses messages motivates every safeguard that follows. Each subsequent snippet adds one guard to fix one failure the previous version left open, so by the end you will have derived the full effectively-once pipeline as a sequence of forced responses to concrete failures.

```go
// send is at-most-once: if the network drops the message, it is lost,
// and nothing here ever notices or recovers.
func send(ctx context.Context, conn net.Conn, msg []byte) error {
    if err := writeFrame(conn, msg); err != nil {
        return fmt.Errorf("send: %w", err) // transport error is visible...
    }
    return nil // ...but a SILENT network drop after write is not.
}
```

The trap here is that `send` returning `nil` does *not* mean the message was delivered — only that it was handed to the transport. A message can be written successfully and then vanish in the network, and this function will report success. This is at-most-once masquerading as reliable: it looks correct because errors are checked, but the *absence* of an error does not imply delivery. Any system that treats a successful `send` as "delivered" has silently chosen at-most-once and will lose messages under real network conditions.

This snippet is the "before" picture that motivates everything after it. Its deceptive correctness — clean error handling, no obvious bug — is exactly why accidental at-most-once is so common. The fix is not to check the error more carefully; the error checking is already fine. The fix is to add an *acknowledgement loop* so that "done" means "the receiver confirmed processing," not "the transport accepted the bytes." That single change — waiting for an ack and retrying until it arrives — is the leap from at-most-once to at-least-once, and it is the subject of the next snippet.

### 5.2 At-least-once: retry until acknowledged

To get at-least-once, the sender must wait for an ack and retry (with backoff and jitter) until it arrives, bounded by a deadline.

```go
// sendReliable retries until the receiver acks, giving at-least-once.
// The message carries a STABLE id reused across retries so the receiver
// can deduplicate. Backoff+jitter avoids retry storms.
func sendReliable(ctx context.Context, t Transport, m Message) error {
    base := 50 * time.Millisecond
    for attempt := 0; ; attempt++ {
        err := t.SendAndAwaitAck(ctx, m) // m.ID is constant across retries
        if err == nil {
            return nil // acked: processed at least once, we can stop
        }
        if !isTransient(err) {
            return fmt.Errorf("send %s: %w", m.ID, err)
        }
        backoff := time.Duration(rand.Int63n(int64(base * (1 << min(attempt, 20))) + 1))
        select {
        case <-ctx.Done():
            return fmt.Errorf("send %s aborted: %w", m.ID, ctx.Err())
        case <-time.After(backoff):
        }
    }
}
```

The two load-bearing details are the *stable message ID* (`m.ID` is set once, before the first attempt, and reused on every retry) and the *retry-until-acked* loop. The stable ID is what makes the inevitable duplicates deduplicatable downstream — regenerating it per attempt would defeat all dedup. The retry loop is the engine of at-least-once: it never gives up (until the deadline) so the message is never lost, at the cost of resending — and thus duplicating — whenever an ack is lost. This function *guarantees* duplicates will sometimes occur; that is not a flaw but the defining property of at-least-once, and it obligates the receiver to be idempotent.

Notice the backoff-with-jitter in the retry delay, carried over from file 01. Under at-least-once, retries are not just a client-side concern; they are the mechanism by which the *broker* redelivers unacked messages too. If either the sender's retries or the broker's redeliveries lack backoff and jitter, a struggling downstream gets hammered by synchronized resends — the retry storm that turns a blip into an outage. The `min(attempt, 20)` cap on the shift prevents the backoff from overflowing into absurd durations on a persistently failing message; in practice you would also cap total attempts and dead-letter after exhaustion, which §5.9 adds. The reliability of at-least-once is only as good as the *politeness* of its retries.

### 5.3 Ack timing: the receiver side done right

The receiver must ack only *after* durably processing, or it silently degrades to at-most-once. This is the most consequential single line of code in any consumer, so the snippet below is worth reading with the crash-marker technique from the section intro: place an imaginary crash at each line and ask whether the result is a safe redelivery or an unsafe loss.

```go
// handle processes a message and acks AFTER durable processing.
// A crash before ack causes a safe redelivery (handled by dedup in §5.5).
func handle(ctx context.Context, delivery Delivery) error {
    // 1. Process and DURABLY persist the effect. Not just in memory.
    if err := processAndPersist(ctx, delivery.Message); err != nil {
        // Processing failed: NACK so the broker redelivers (or DLQs).
        return delivery.Nack(ctx) // do NOT ack; the work is not done
    }
    // 2. Only now, after durable success, acknowledge.
    if err := delivery.Ack(ctx); err != nil {
        // Ack failed: the broker will redeliver; dedup makes it safe.
        return fmt.Errorf("ack %s: %w", delivery.Message.ID, err)
    }
    return nil
}
```

The correctness of the entire delivery pipeline hinges on the *ordering* in this function: process-and-persist, *then* ack. If you swap them (ack first, then process), a crash between the two loses the message — at-most-once. If you ack after only *in-memory* processing, a crash before the persistence flush loses it too. The `Nack` path is equally important: on a processing failure, you must *not* ack, so the broker redelivers (or eventually dead-letters) rather than silently dropping the work. Note that an ack failure after successful processing is *safe* — it merely triggers a redelivery that dedup will neutralize — which is why the effect must be durable before the ack, not after.

The asymmetry between the two failure directions is the whole point and deserves to be stated plainly. A crash (or ack failure) *after* the durable write but *before* the ack causes a *redelivery* — which is safe, because idempotent processing turns the redelivery into a no-op. A crash *after* the ack but *before* the durable write causes *loss* — which is catastrophic, because the message is gone and will never be redelivered. The design therefore deliberately arranges for all crash windows to fall on the *safe* side (redelivery) rather than the *unsafe* side (loss), by always durably persisting before acking. "Prefer a safe duplicate over an unsafe loss" is the guiding principle, and it is why ack-after-durable-processing is non-negotiable for any message that matters.

### 5.4 Dedup with a durable store (with the race made explicit)

A first dedup attempt uses a separate "seen" store — and reveals the check-then-act race.

```go
// UNSAFE under concurrency: check-then-act has a race window.
func handleWithNaiveDedup(ctx context.Context, s SeenStore, m Message) error {
    seen, err := s.Contains(ctx, m.ID) // CHECK
    if err != nil {
        return fmt.Errorf("dedup check %s: %w", m.ID, err)
    }
    if seen {
        return nil // duplicate: skip effect, but still ack upstream
    }
    if err := applyEffect(ctx, m); err != nil { // ACT
        return fmt.Errorf("apply %s: %w", m.ID, err)
    }
    return s.Add(ctx, m.ID) // RECORD (too late: two dups can both reach here)
}
```

This code is correct *sequentially* but broken *concurrently*: if two duplicates of `m` arrive at once, both can execute `Contains` (both see "not seen") before either reaches `Add`, so both apply the effect — a double effect despite the dedup. The window between CHECK and RECORD is the vulnerability. This is not a hypothetical; at scale, concurrent redelivery of the same message absolutely happens (e.g., a broker redelivering after a slow consumer, or two consumers briefly overlapping during a rebalance). The lesson is that dedup-as-a-separate-step is fundamentally racy, which motivates fusing dedup with the effect — the inbox pattern of §5.6.

It is tempting to "fix" this race by wrapping the check and record in a lock, and indeed a lock *would* close the window on a single machine. But a lock does not help when the duplicates are being processed on *different machines* (two consumer instances), which is precisely the distributed case. A distributed lock could work but reintroduces all the complexity and fencing-token concerns of Phase 4 — a heavy hammer for a problem the database can solve for free. The clean solution is to let the *database's* concurrency control (a unique constraint) serialize the two inserts, which works across machines because they all talk to the same database. This is a recurring theme: when you need atomicity across concurrent, possibly-distributed operations, pushing the atomicity into a shared transactional store is usually simpler and more robust than building your own coordination.

### 5.5 The idempotent consumer via a unique constraint

The robust fix makes the effect *naturally* idempotent by keying it on the message ID under a database unique constraint, so a duplicate fails atomically. This is the single most important pattern in the file — the inbox / idempotent-consumer core — and it is worth memorizing its shape: begin transaction, insert the message ID (unique constraint), on violation skip, else apply the effect, commit. That five-step skeleton, applied to any at-least-once stream, yields effectively-once processing.

```go
// applyIdempotent uses a unique constraint on message_id to make the
// effect exactly-once WITHOUT a separate check-then-act race.
func applyIdempotent(ctx context.Context, db *sql.DB, m Message) error {
    tx, err := db.BeginTx(ctx, nil)
    if err != nil {
        return fmt.Errorf("begin: %w", err)
    }
    defer tx.Rollback() // no-op if committed

    // The unique constraint on processed(message_id) is the dedup:
    // a duplicate insert fails, and we treat that as "already done".
    _, err = tx.ExecContext(ctx,
        `INSERT INTO processed (message_id, at) VALUES ($1, now())`, m.ID)
    if isUniqueViolation(err) {
        return nil // duplicate: effect already applied, just ack
    }
    if err != nil {
        return fmt.Errorf("record processed %s: %w", m.ID, err)
    }

    // Apply the business effect in the SAME transaction as the dedup record.
    if err := applyEffectTx(ctx, tx, m); err != nil {
        return fmt.Errorf("apply %s: %w", m.ID, err)
    }
    return tx.Commit() // effect + dedup record commit atomically
}
```

The elegance here is that the dedup record and the business effect commit in *one transaction*, so there is no window in which one exists without the other and no check-then-act race. The database's unique constraint on `message_id` does the deduplication *atomically* as a side effect of the insert: a duplicate insert fails, we recognize the failure as "already processed," and skip the effect. Because the insert and the effect are in the same transaction, a duplicate either finds the record already committed (and skips) or races and loses the unique-constraint contest (and skips). This is the inbox pattern's core, and it is the correct, race-free way to achieve idempotent processing.

One design decision hidden here is what to store in the `processed` table beyond the ID. The minimal version stores just the message ID, which is enough to skip duplicates. A richer version also stores the *result* of processing, so that a duplicate can return the *same response* the original produced — important when the caller expects a reply (the Stripe idempotency-key model). For a fire-and-forget effect (credit a balance), storing just the ID suffices; for a request/response effect (create a resource and return its ID), you must store the result so the duplicate returns it rather than an error. Deciding which you need is a small but consequential design judgment: store-just-the-ID for effects, store-the-result for request/response idempotency.

A second decision is *retention*: the `processed` table grows without bound if you never prune it. Because duplicates arrive close together in time (§1.6), you can safely delete `processed` rows older than a chosen window (hours to days) with a background job, bounding the table's size. The trade-off is that a duplicate arriving *after* the window would be re-processed — acceptable for most workloads, since real retries never take that long, but something to size deliberately. For the highest-stakes effects, you can back the time-windowed dedup with a permanent business-level unique constraint (e.g., on `order_id`) so that even a post-window duplicate cannot double-apply. This layering — time-windowed dedup for the common case, a permanent constraint for the tail — is the belt-and-suspenders pattern for critical effects.

### 5.6 The transactional outbox (reliable, atomic publishing)

The outbox solves the dual-write problem: write the business state and the outgoing event in one DB transaction, then relay the event asynchronously. This is the single most valuable pattern in the file for everyday service development, because nearly every service that owns data *and* needs to tell other services about changes faces the dual-write problem, and the outbox is the standard cure. Study it until it is reflexive; the moment you write "save X, then publish an event about X," a mental alarm should fire and redirect you to the outbox.

```go
// placeOrder writes the order AND the event to publish in ONE transaction.
// No dual-write crash window: both commit or neither does.
func placeOrder(ctx context.Context, db *sql.DB, order Order) error {
    tx, err := db.BeginTx(ctx, nil)
    if err != nil {
        return fmt.Errorf("begin: %w", err)
    }
    defer tx.Rollback()

    if err := insertOrderTx(ctx, tx, order); err != nil {
        return fmt.Errorf("insert order: %w", err)
    }
    // Insert the event into the OUTBOX table in the same transaction.
    event := OrderPlaced{OrderID: order.ID, MessageID: newUUID()}
    if err := insertOutboxTx(ctx, tx, event); err != nil {
        return fmt.Errorf("insert outbox: %w", err)
    }
    return tx.Commit() // order + event committed atomically
}
```

```go
// outboxRelay runs continuously, publishing unsent outbox rows to the
// broker with at-least-once semantics, then marking them sent. Bounded
// batch size; context-driven shutdown; safe to run as a single worker.
func outboxRelay(ctx context.Context, db *sql.DB, pub Publisher) error {
    ticker := time.NewTicker(200 * time.Millisecond)
    defer ticker.Stop()
    for {
        select {
        case <-ctx.Done():
            return ctx.Err()
        case <-ticker.C:
        }
        rows, err := fetchUnsent(ctx, db, 100) // bounded batch
        if err != nil {
            return fmt.Errorf("fetch outbox: %w", err)
        }
        for _, row := range rows {
            // At-least-once publish: MessageID lets consumers dedup.
            if err := pub.Publish(ctx, row.Topic, row.MessageID, row.Payload); err != nil {
                break // transient: retry this row on the next tick
            }
            if err := markSent(ctx, db, row.ID); err != nil {
                // Published but not marked: will republish -> duplicate,
                // which is fine because consumers dedup on MessageID.
                break
            }
        }
    }
}
```

The outbox turns an impossible cross-system atomic write into a possible single-system one. The business write and the event both land in the database atomically, so there is no phantom-event or lost-event crash window. The relay then reads unsent events and publishes them at-least-once, marking each sent. Crucially, the relay is *allowed* to produce duplicates — if it publishes and then crashes before marking sent, it will republish on restart — because the `MessageID` lets downstream consumers dedup. Notice how this composes: outbox gives at-least-once *publishing*, consumers give idempotent *processing*, and the combination is end-to-end effectively-once. The outbox does not need to be perfectly exactly-once because the idempotent consumer catches its duplicates.

There are two common implementations of the relay, and the choice matters operationally. The *polling* relay shown here periodically queries for unsent rows — simple, portable, but it adds query load and a latency floor equal to the poll interval. The *log-tailing* relay (change-data-capture, as Debezium does) instead reads the database's transaction log directly, learning of new outbox rows the instant they commit — lower latency and lower load, but it requires CDC infrastructure and tighter coupling to the database's internals. For many systems the polling relay is entirely adequate and far simpler; reach for CDC when latency or query-load pressure justifies the added complexity. Either way, the correctness argument is identical: publish at-least-once, mark sent after confirming publish, tolerate duplicates.

A subtle ordering concern in the relay: if events must be published *in order*, the relay must process outbox rows in insertion order and must not skip a failed row to publish a later one (which would reorder). The `break` on error in the loop above does exactly this — it stops the batch at the first failure and retries from there next tick, preserving order. If you instead `continue`-d past a failed row, you would publish later events before an earlier one recovers, violating order. This is the delivery/ordering interaction of §1.8 showing up concretely in the relay: preserving order under retries means blocking the stream behind a failure (head-of-line blocking) rather than skipping ahead.

### 5.7 The inbox pattern (atomic, dedup-safe consuming)

The inbox is the consumer-side mirror of the outbox: record the message ID and apply the effect in one transaction, so processing is idempotent and dedup is race-free. It is exactly the `applyIdempotent` of §5.5, framed as the counterpart to the outbox. Together they bracket the pipeline: the outbox guarantees nothing is lost or phantom on the way *out* of the producer, and the inbox guarantees nothing is double-applied on the way *in* to the consumer. The diagram below shows how they compose across an at-least-once broker to yield end-to-end effectively-once.

```text
END-TO-END EFFECTIVELY-ONCE PIPELINE:

  Producer                Broker (at-least-once)          Consumer
  ┌─────────────┐         ┌──────────────────┐            ┌──────────────┐
  │ OUTBOX:     │ relay   │  may deliver a    │  deliver   │ INBOX:       │
  │ write state │────────>│  message 1..N     │───────────>│ record id +  │
  │ + event in  │ at-     │  times (dupes)    │  (dupes)   │ effect in ONE│
  │ ONE txn     │ least-  │                   │            │ txn (unique  │
  └─────────────┘ once    └──────────────────┘            │ constraint)  │
                                                           └──────────────┘
   atomic publish          duplicates possible             atomic dedup
        │                         │                              │
        └── no lost/phantom ──────┴──── neutralized by ──────────┘
                event                    idempotent consumer
```

The diagram shows the full pipeline and why it is correct. The outbox guarantees the event is published if and only if the state was written (atomic, no dual-write bug). The broker guarantees at-least-once (no loss, possible duplicates). The inbox guarantees the effect is applied at most once per message ID (atomic dedup via unique constraint). Composing "published iff written" + "delivered at least once" + "applied at most once" yields "applied exactly once for effect" — effectively-once, end to end, built entirely from achievable pieces despite exactly-once delivery being impossible. This pipeline is the practical crown jewel of the whole file.

The compositional reasoning is worth spelling out because it is how you *prove* an end-to-end guarantee from component guarantees. Each stage contributes a partial guarantee, and the guarantees *compose* to give the whole: "published iff written" (from the outbox) times "at least once" (from the broker) gives "delivered at least once iff written" — nothing is lost that should exist and nothing exists that should not. Layering "applied at most once per ID" (from the inbox) on top squeezes the "at least once" down to "exactly once for effect." This kind of *guarantee arithmetic* — establishing what each stage promises and multiplying the promises together — is the disciplined way to reason about complex pipelines, and it is far more reliable than testing, because it covers failure combinations that testing would never happen to hit.

Note also that the pipeline is *robust to which stage duplicates*. The outbox relay might duplicate (crash before mark-sent); the broker might duplicate (redelivery after lost ack); a consumer rebalance might briefly duplicate. It does not matter *which* stage introduces the duplicate, because the inbox at the end catches all of them by message ID. This robustness-to-duplicate-source is why the design is so resilient: you do not have to reason about every possible duplicate origin, only ensure a stable ID flows end-to-end and the final consumer dedups on it. Concentrating the dedup at the effect boundary, rather than trying to prevent duplicates at every stage, is both simpler and more correct.

### 5.8 A Python idempotent consumer (secondary language)

For readers more comfortable with Python, here is the idempotent-consumer core using a database unique constraint, mirroring §5.5. Seeing the same pattern in a second language reinforces that effectively-once is a *pattern*, not a language or framework feature — the concepts (stable ID, unique constraint, atomic transaction) translate directly, and only the surface syntax differs.

```python
from __future__ import annotations

import sqlite3
from typing import Any


def apply_idempotent(conn: sqlite3.Connection, message_id: str, payload: dict[str, Any]) -> None:
    """Apply an effect exactly once per message_id, race-free.

    The UNIQUE constraint on processed(message_id) does the dedup atomically:
    a duplicate INSERT raises IntegrityError, which we treat as 'already done'.
    """
    try:
        with conn:  # transaction: dedup record + effect commit together
            conn.execute(
                "INSERT INTO processed (message_id) VALUES (?)", (message_id,)
            )
            _apply_effect(conn, payload)  # same transaction as the dedup record
    except sqlite3.IntegrityError:
        # Duplicate delivery: the effect already happened. Safely ignore.
        return
```

The Python version makes the same point as the Go version: the unique constraint is the deduplicator, and putting the dedup record and the effect in one transaction (`with conn:`) eliminates the check-then-act race. The `IntegrityError` on a duplicate insert is not an error to be feared but the *signal* that this message was already processed — caught and turned into a safe no-op. This pattern is portable across languages and databases; only the syntax for "unique constraint" and "transaction" changes.

The portability is worth emphasizing because it means the effectively-once pattern is *not* tied to any particular broker, language, or framework. Whether you use PostgreSQL or MySQL or SQLite, Go or Python or Java, RabbitMQ or Kafka or SQS, the core is identical: a stable message ID, a unique constraint that deduplicates atomically, and the effect committed in the same transaction as the dedup record. This universality is why understanding the *pattern* matters more than memorizing any one system's API — once you grasp "atomic dedup via unique constraint," you can implement effectively-once on top of any at-least-once transport with any transactional store. The pattern is the transferable asset; the specific syntax is a detail you look up.

### 5.9 Dead-letter handling and bounded retries (pseudocode)

Poison messages must be bounded and routed aside, or they stall the whole consumer.

```text
CONSUMER LOOP WITH BOUNDED RETRIES AND DEAD-LETTER QUEUE:

  on message m:
    attempts = redelivery_count(m)
    if attempts > MAX_ATTEMPTS:
        publish(m) -> dead_letter_queue     # park the poison message
        ack(m)                               # remove from main queue
        return
    try:
        process_idempotent(m)                # dedup-safe effect
        ack(m)
    except transient_error:
        nack(m, requeue=True)                # redeliver after backoff
    except permanent_error:
        publish(m) -> dead_letter_queue      # no point retrying
        ack(m)
```

This loop combines several delivery-semantics disciplines. It bounds retries (`MAX_ATTEMPTS`) so a poison message cannot loop forever and block the queue (§3.6). It distinguishes transient errors (requeue for retry) from permanent ones (dead-letter immediately, since retrying cannot help). And it routes exhausted or permanently-failing messages to a *dead-letter queue* — a side channel where they can be inspected and reprocessed manually — rather than dropping them (which would be data loss) or retrying forever (which would be an outage). The DLQ is the safety valve that lets the main pipeline stay healthy in the presence of individual bad messages.

The DLQ embodies a subtle but important principle: *a message that cannot be processed is still data that must not be lost*. Dropping a poison message would be silent data loss (bad); retrying it forever would stall the pipeline (also bad); the DLQ is the third option that is neither — it *preserves* the message for later handling while *unblocking* the main flow. This is why the DLQ must be *monitored*: messages accumulating there represent real, unprocessed work — perhaps a bug in the consumer, perhaps genuinely malformed input — and an unwatched DLQ is just deferred data loss. Mature teams alert on DLQ depth and have a runbook for inspecting, fixing, and reprocessing its contents, treating it as a first-class part of the pipeline rather than a forgotten dead end.

The transient/permanent distinction in the loop also deserves emphasis because getting it wrong wastes resources or loses data. Dead-lettering a *transient* failure (a momentary downstream outage) prematurely abandons a message that would have succeeded on retry — an unnecessary trip to the DLQ. Retrying a *permanent* failure (a malformed message) forever, or up to MAX_ATTEMPTS, wastes attempts on something that can never succeed and delays the message reaching the DLQ where a human can fix it. As in file 01, a clean, typed error taxonomy that encodes retryability is what lets this branch make the right call automatically rather than guessing. The DLQ is only as good as the transient/permanent classification that feeds it.

### 5.10 Ordering-preserving processing with per-key sequencing (pseudocode)

When order matters, confine ordered work to a single key/partition and process it sequentially. This is the pattern that reconciles the three requirements — ordering, at-least-once, and effectively-once — that might seem to conflict. The key realization is that a single monotonic per-key sequence number can serve *both* ordering enforcement and duplicate detection, so you do not need separate mechanisms that could disagree.

```text
PER-KEY ORDERED, EFFECTIVELY-ONCE CONSUMER:

  partition messages by key k (e.g., account_id) so all events for one
  entity share a partition and are delivered in order within it.

  per partition p (single consumer, sequential):
    for m in p in offset order:
        if m.seq <= last_applied_seq[k]:
            ack(m)                  # duplicate/old: already applied, skip
            continue
        apply_idempotent(m)         # effect + record last_applied_seq[k]
        ack(m)

  Because one consumer owns partition p and processes in offset order,
  and each key's events live in one partition, per-key order is preserved
  even across retries (a retried m is re-applied by the same sequential loop).
```

This pseudocode shows how ordering and effectively-once coexist. By partitioning on the key that must be ordered (account ID) and having a *single* consumer process each partition *sequentially in offset order*, per-key order is preserved. The per-key sequence number (`last_applied_seq`) provides idempotent dedup that also *respects order*: a message with a sequence at or below the last applied is a duplicate or a stale reorder and is skipped. This is the pattern Kafka-based systems use, and it illustrates the §1.8 point that dedup must be designed compatibly with the ordering guarantee — here, a monotonic per-key sequence serves both dedup and order at once.

The elegance of the monotonic sequence is that a *single* mechanism serves *two* purposes that are usually separate. As a dedup mechanism, "skip if seq ≤ last_applied" catches duplicates (a re-delivered message has a sequence already applied). As an ordering mechanism, the same check enforces that events apply in sequence order (an out-of-order early arrival with a *higher* gap would, in a stricter design, be buffered until the gap fills). Combining dedup and ordering into one high-water-mark check is more robust than bolting a separate dedup store onto an ordering scheme, because the two can never disagree — there is only one notion of "how far have I gotten" per key. When your ordering guarantee gives you a monotonic per-key sequence, use it for dedup too; do not maintain a second, independent dedup set that could drift out of sync with the ordering position.

The cost of this design, and its fundamental trade-off, is *parallelism*. Because each partition must be processed by a single consumer sequentially to preserve order, the maximum consumer parallelism equals the number of partitions, and one slow message blocks everything behind it in its partition (head-of-line blocking). This is the price of ordering, and it is why systems that do not *need* per-key order (many analytics and metrics workloads) deliberately forgo it to get unlimited parallelism. Choosing your partition count and key granularity is therefore a balance: too few partitions limits throughput; too coarse a key (e.g., partitioning by region instead of account) forces unrelated events to serialize unnecessarily. The craft is to make the ordering scope exactly as wide as correctness requires and no wider, maximizing the parallelism you can safely extract.

---

## 6. Mental models / diagrams

The diagrams below are deliberately crude; the goal is a memorable picture. Redraw each from memory and annotate it. The most important are the ack-timing diagram (which *is* the at-most/at-least distinction) and the effectively-once pipeline.

### 6.1 The three semantics as delivery counts

```text
Message m sent; how many times is its EFFECT applied?

 AT-MOST-ONCE:    effect count ∈ {0, 1}     (may lose, never duplicate)
   send ──X                                  (lost: 0)
   send ──────> apply                        (ok:   1)

 AT-LEAST-ONCE:   effect count ∈ {1, 2, 3..} (never lose, may duplicate)
   send ──> apply, ack──X, resend ──> apply  (dup:  2)  <- ack lost!

 EFFECTIVELY-ONCE: effect count = 1          (at-least-once + dedup)
   send ──> apply+record, ack──X,
   resend ──> DEDUP HIT, skip effect, ack    (still 1) <- neutralized
```

This diagram is the whole file in one picture. At-most-once risks the 0 (loss). At-least-once risks the 2+ (duplicate). Effectively-once uses at-least-once underneath (so it never hits 0) but adds dedup (so it never exceeds 1), landing exactly on 1 *for effect* even though *delivery* may be 2. The arrow labeled "ack lost!" is the crux: it is the ambiguous timeout of file 01, and it is why the resend happens. Effectively-once does not prevent the resend; it makes the resend's effect a no-op.

If you commit one image from this file to memory, make it this one. It captures the three semantics not as abstract definitions but as *outcomes* — how many times the effect actually happens — which is what your users and your ledger care about. And it makes the central move visible: effectively-once is not a fourth, magical delivery mode; it is at-least-once (never 0) plus dedup (never 2+), squeezing the count to exactly 1. Everything else in the file is machinery for implementing that squeeze correctly under crashes, concurrency, and reordering.

### 6.2 Ack timing decides the semantic

```text
                     CRASH HERE →
 receive ──> [process+persist] ──> ack
             ↑                  ↑
   crash before ack after      crash after ack, before persist?
   process = redeliver         (only if you ack too early)
   (at-least-once, SAFE)       = LOST work (at-most-once, UNSAFE)

 RULE: ack AFTER durable processing. Then every crash before the ack
       is a safe redelivery; every state after the ack is durable.
```

The diagram pins down the single most common delivery bug. The safe design (ack after durable processing) makes the crash window *before* the ack, where a crash simply causes a safe redelivery. The unsafe design (ack before processing) makes the crash window *after* the ack, where a crash loses the work. The position of the ack relative to the durable write *is* the choice between at-least-once and at-most-once — there is no more important single decision in consumer design.

The reason this bug is so pervasive is that many client libraries default to *auto-ack*, acking on receipt for convenience, which is precisely the unsafe timing. A developer who accepts the default and writes processing code after the (already-sent) ack has silently built at-most-once while believing they have reliable delivery. The fix is almost always the same: switch to *manual ack* and move the ack to *after* the durable write. When reviewing any consumer, the first question to ask is "when does this ack, relative to the durable effect?" — because the answer determines the delivery semantic more than any other single line of code.

### 6.3 The dual-write problem and the outbox fix

```text
DUAL-WRITE (broken): two systems, no shared transaction

  write DB ✓ ──CRASH──> publish ✗   =>  order exists, no event (stuck)
  publish ✓ ──CRASH──> write DB ✗   =>  event exists, no order (phantom)

OUTBOX (fixed): one system, one transaction

  ┌── single DB transaction ──┐
  │  write order  + write      │  ✓ both or neither (atomic)
  │  outbox event              │
  └────────────────────────────┘
        │
        └─> relay reads outbox, publishes at-least-once, marks sent
            (relay duplicates are fine: consumers dedup on MessageID)
```

The top half shows why dual-write is unfixable by ordering the two writes — every ordering has a fatal crash window. The bottom half shows the outbox turning two cross-system writes into one atomic single-system write plus an asynchronous relay. The relay's own at-least-once behavior (it may republish after a crash) is deliberately tolerated because the downstream idempotent consumer neutralizes those duplicates. This is the pattern to reach for whenever you must "update state and publish an event" together.

The key realization the diagram encodes is that the outbox does not *eliminate* the unreliability between the database and the broker — that unreliability is fundamental and cannot be eliminated. Instead, it *relocates* the unreliability to a place where it is harmless: the relay may publish duplicates, but never phantoms and never losses, and duplicates are caught downstream. Compare this to the naive dual-write, which relocates *nothing* and leaves the unreliability exactly where it does maximum damage (a crash between two committed-independently writes). Good distributed design is often not about removing unreliability but about *moving* it to where you have a cheap defense against it — and the outbox is a textbook example of that move.

### 6.4 Deduplication and the check-then-act race

```text
NAIVE DEDUP (racy):  two duplicates arrive concurrently

  dup A: check(seen?) NO ─────────┐
  dup B: check(seen?) NO ──────┐  │
  dup A: apply effect          │  │  <- BOTH apply! double effect
  dup B: apply effect          │  │
  dup A: record seen ──────────┘  │
  dup B: record seen ─────────────┘

ATOMIC DEDUP (safe):  unique constraint in the effect transaction

  dup A: BEGIN; insert id (ok); apply; COMMIT      <- effect once
  dup B: BEGIN; insert id (UNIQUE VIOLATION); skip <- no effect
```

The race is the gap between "check" and "record": two concurrent duplicates both pass the check before either records. Fusing the dedup (unique insert) with the effect in one transaction closes the gap — the database serializes the two inserts, one wins and applies the effect, the other hits the unique-constraint violation and safely skips. This is why the inbox pattern (atomic dedup + effect) is strictly safer than any separate check-then-act dedup, and why correctness-critical consumers should always use it.

This diagram illustrates a general lesson about concurrency that extends well beyond dedup: *check-then-act is almost always a race unless the two steps are atomic*. The pattern "look whether X exists, and if not, create it" is a classic bug in every domain — file creation, cache population, lock acquisition — because between the look and the create, someone else can act. The robust fixes are always the same shape: make the check-and-act a single atomic operation (a unique constraint, a compare-and-swap, an atomic "create if not exists"). Recognizing the check-then-act anti-pattern and knowing to fuse the two steps atomically is a transferable skill; dedup is just one prominent instance where it matters.

### 6.5 The Two Generals' regress

```text
Why exactly-once DELIVERY is impossible:

  A: "attack at dawn" ──────> B   (did it arrive? A can't know)
  B: "ack" ──────────────────> A   (did ack arrive? B can't know)
  A: "ack of ack" ───────────> B   (did it arrive? A can't know)
  ... every message might be the lost one; certainty never arrives.

  Consequence: sender must choose:
    stop after last send  -> risk LOSS      (at-most-once)
    resend until acked     -> risk DUPLICATE (at-least-once)
  There is no third option at the DELIVERY level.
```

The diagram makes the impossibility concrete: no matter how many acks-of-acks you add, the *last* one might be lost, so certainty never arrives. This is not a limitation of current technology; it is a logical impossibility over a lossy channel. Accepting it is liberating: it tells you to stop chasing exactly-once delivery and instead invest in making duplicates harmless (idempotency, dedup), which *is* achievable. Every honest system works within this boundary.

A useful way to inoculate yourself against the "just add one more ack" instinct is to notice that the impossibility is about *knowledge*, not about *delivery mechanics*. The messages may well all arrive; the problem is that the sender can never *know* they arrived, because knowledge would require an infinite chain of confirmations. Since the sender's *decision* (stop or resend) must be based on what it knows, and it can never know delivery for certain, its decision must tolerate being wrong — which means either accepting possible loss (stop) or possible duplication (resend). The impossibility is epistemic, and that is why no engineering of the *channel* escapes it; the only escape is to make the *consequences* of the sender's unavoidable uncertainty harmless, which is exactly what idempotency does.

---

## 7. Code snippet

The complete, runnable-flavored example below implements an end-to-end effectively-once pipeline in Go using SQLite as the durable store: a transactional outbox on the producer side, an at-least-once relay, and an idempotent (inbox) consumer, with a simulated lossy/duplicating channel so you can observe duplicates being neutralized. It uses only the standard library plus a SQL driver, follows the repo's conventions, and is structured to be reasoned about under crashes and duplicates.

This is the file's crown-jewel example because it composes all three key patterns — outbox, at-least-once relay, and inbox — into a single working pipeline, and demonstrates that they interlock to produce effectively-once *end to end*. Read it not line by line but as three cooperating pieces: the producer's atomic write (no dual-write bug), the relay's tolerated-duplicate publishing (at-least-once), and the consumer's atomic dedup (idempotent inbox). The correctness of the whole emerges from the composition, exactly as the guarantee arithmetic of §5.7 predicts, and the best way to convince yourself is to run it against an adversarial channel and watch the final state stay correct.

```go
// Package effonce demonstrates end-to-end effectively-once processing:
// transactional outbox + at-least-once relay + idempotent inbox consumer.
package effonce

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

// --- Schema (run once) ---
// CREATE TABLE orders     (id TEXT PRIMARY KEY, total_cents INTEGER);
// CREATE TABLE outbox     (id INTEGER PRIMARY KEY AUTOINCREMENT,
//                          message_id TEXT, topic TEXT, payload BLOB,
//                          sent INTEGER DEFAULT 0);
// CREATE TABLE processed  (message_id TEXT PRIMARY KEY, at TEXT);
// CREATE TABLE balances   (account TEXT PRIMARY KEY, cents INTEGER);

// PlaceOrder writes the order and the outbound event atomically (outbox).
func PlaceOrder(ctx context.Context, db *sql.DB, orderID string, cents int64, msgID string) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin: %w", err)
	}
	defer tx.Rollback()

	if _, err := tx.ExecContext(ctx,
		`INSERT INTO orders (id, total_cents) VALUES (?, ?)`, orderID, cents); err != nil {
		return fmt.Errorf("insert order: %w", err)
	}
	// Same transaction: enqueue the event to publish.
	if _, err := tx.ExecContext(ctx,
		`INSERT INTO outbox (message_id, topic, payload) VALUES (?, ?, ?)`,
		msgID, "orders", []byte(orderID)); err != nil {
		return fmt.Errorf("insert outbox: %w", err)
	}
	return tx.Commit() // atomic: order + event
}

// Publisher abstracts the (unreliable) broker.
type Publisher interface {
	Publish(ctx context.Context, topic, messageID string, payload []byte) error
}

// RunRelay publishes unsent outbox rows at-least-once until ctx is done.
func RunRelay(ctx context.Context, db *sql.DB, pub Publisher) error {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
		rows, err := db.QueryContext(ctx,
			`SELECT id, message_id, topic, payload FROM outbox WHERE sent = 0 LIMIT 100`)
		if err != nil {
			return fmt.Errorf("query outbox: %w", err)
		}
		type item struct {
			id                 int64
			messageID, topic   string
			payload            []byte
		}
		var batch []item
		for rows.Next() {
			var it item
			if err := rows.Scan(&it.id, &it.messageID, &it.topic, &it.payload); err != nil {
				rows.Close()
				return fmt.Errorf("scan outbox: %w", err)
			}
			batch = append(batch, it)
		}
		rows.Close()

		for _, it := range batch {
			if err := pub.Publish(ctx, it.topic, it.messageID, it.payload); err != nil {
				break // transient: retry on next tick (may duplicate: OK)
			}
			if _, err := db.ExecContext(ctx,
				`UPDATE outbox SET sent = 1 WHERE id = ?`, it.id); err != nil {
				break // published but not marked: will republish (dedup handles it)
			}
		}
	}
}

// ConsumeIdempotent applies an effect exactly once per messageID (inbox).
func ConsumeIdempotent(ctx context.Context, db *sql.DB, messageID string, orderID string, cents int64) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin: %w", err)
	}
	defer tx.Rollback()

	// Dedup: unique PK on processed(message_id). Duplicate => skip.
	_, err = tx.ExecContext(ctx,
		`INSERT INTO processed (message_id, at) VALUES (?, ?)`, messageID, time.Now().UTC().String())
	if isUnique(err) {
		return nil // already processed: safe no-op
	}
	if err != nil {
		return fmt.Errorf("record processed %s: %w", messageID, err)
	}

	// Effect in the SAME transaction as the dedup record.
	if _, err := tx.ExecContext(ctx,
		`INSERT INTO balances (account, cents) VALUES (?, ?)
		 ON CONFLICT(account) DO UPDATE SET cents = cents + excluded.cents`,
		orderID, cents); err != nil {
		return fmt.Errorf("apply effect %s: %w", messageID, err)
	}
	return tx.Commit() // effect + dedup record atomic
}

func isUnique(err error) bool {
	// Driver-specific in practice; illustrative here.
	return err != nil && errors.Is(err, errUniqueViolation)
}

var errUniqueViolation = errors.New("unique constraint violation")
```

Study this as a working template for effectively-once. `PlaceOrder` is the outbox: state and event in one transaction, so no dual-write bug. `RunRelay` is at-least-once publishing: it may republish after a crash, deliberately, because the consumer dedups. `ConsumeIdempotent` is the inbox: the unique PK on `processed(message_id)` deduplicates atomically, and the effect commits in the same transaction, so a duplicate delivery either finds the record already there (skips) or loses the unique-constraint race (skips) — never a double effect. Feed it a channel that randomly drops acks and duplicates messages, and you will observe the balance updated exactly once per order despite many redeliveries. That observation — correct effect under adversarial delivery — is the payoff of the whole design.

Note the disciplined engineering details that make this production-shaped rather than a toy. Every function takes a `context.Context` and honors it, so shutdown and deadlines propagate. The relay uses a *bounded* batch (`LIMIT 100`) so a huge outbox backlog cannot blow up memory in one query — the "bounded work, never unbounded" rule. Errors are wrapped with context (`fmt.Errorf(... %w ...)`) so a failure is traceable to its source. The relay `break`s on the first publish error rather than plowing ahead, preserving order and avoiding hammering a failing broker. And the effect uses an upsert (`ON CONFLICT ... DO UPDATE`) so it is naturally idempotent at the SQL level too, belt-and-suspenders with the `processed` dedup. These details are not incidental polish; they are what separate a correct-under-failure system from one that works only in the demo.

Observe, finally, what this example still delegates elsewhere. It does not implement bounded retries or a dead-letter queue (§5.9) — a permanently-failing message would loop. It does not implement per-key ordering (§5.10) — it assumes independent effects. It does not implement the time-windowed pruning of the `processed` table (§5.5) — it would grow forever. Each omission corresponds to a concern discussed separately, and a real system would compose all of them. Seeing the *core* effectively-once mechanism here, cleanly, and knowing which production concerns wrap around it, is exactly the decomposition that lets you build the full thing without conflating its parts.

---

## 7b. Worked example (trace, step by step)

Let us trace a single order through the effectively-once pipeline across a relay crash (causing a duplicate publish) and an ack loss (causing a redelivery), showing the effect applied exactly once. Use a logical time *t*; there is no global clock.

The scenario is chosen to exercise *both* sources of duplication at once — a producer-side duplicate (relay crash before marking sent) and a consumer-side duplicate (lost ack causing redelivery) — because real systems suffer both, sometimes simultaneously. Watching the single balance stay correct through this double assault is the most convincing demonstration that the outbox + at-least-once + inbox composition genuinely delivers exactly-once *effect*. Follow each step with the §6.1 count diagram in mind, tallying how many times the *effect* (crediting the balance) actually fires versus how many times the message is *delivered*.

**Setup.** A customer places order `ord-77` for 5000 cents. The producer generates message ID `msg-abc` (stable). The `orders`, `outbox`, `processed`, and `balances` tables are empty. Account `ord-77` has no balance row yet.

**t=0 — PlaceOrder (outbox write).** `PlaceOrder` begins a transaction, inserts `orders(ord-77, 5000)`, inserts `outbox(message_id=msg-abc, topic=orders, payload=ord-77, sent=0)`, and commits. Both rows are now durable, atomically. If the process had crashed *before* commit, neither would exist — no phantom, no lost event. The outbox has done its job: the event exists *iff* the order exists.

**t=1 — Relay publishes.** `RunRelay` queries unsent outbox rows, finds `msg-abc`, and calls `pub.Publish("orders", "msg-abc", "ord-77")`. The broker accepts it. The relay is *about* to mark it sent.

**t=2 — Relay crashes before marking sent.** The process dies after the publish succeeded but *before* the `UPDATE outbox SET sent=1`. So the broker has the message, but the outbox still shows `sent=0`. This is the deliberately-tolerated duplicate window: on restart, the relay will see `msg-abc` as unsent and publish it *again*.

**t=3 — Relay restarts, publishes again (duplicate).** The relay comes back, queries unsent rows, finds `msg-abc` still `sent=0`, and publishes it a *second* time. Now the broker has delivered `msg-abc` twice. This is at-least-once in action: the relay never loses the event, at the cost of a duplicate. This time it succeeds in marking `sent=1`, so no third publish.

**t=4 — Consumer processes delivery #1.** The consumer receives `msg-abc` (first copy) and calls `ConsumeIdempotent`. It begins a transaction, inserts `processed(msg-abc)` — *succeeds* (first time seen) — and applies the effect: `balances(ord-77) = 0 + 5000 = 5000`. It commits. The balance is now 5000, and `msg-abc` is recorded as processed. The consumer acks.

**t=5 — The ack is lost.** The consumer's ack to the broker is lost in the network (the ambiguous timeout again). The broker, not having seen the ack, will redeliver `msg-abc` — a *second* processing attempt of the same message, on top of the second *publish* from t=3. Duplicates are piling up, exactly as at-least-once predicts.

**t=6 — Consumer processes delivery #2 (duplicate).** The consumer receives `msg-abc` again and calls `ConsumeIdempotent`. It begins a transaction and tries to insert `processed(msg-abc)` — but this violates the unique primary key (the row from t=4 is already committed). `isUnique(err)` is true, so the function returns `nil` *without applying the effect*. The balance stays 5000. The consumer acks (successfully this time, or not — either way it is safe).

**t=7 — Any further duplicates.** However many more times `msg-abc` is delivered (from the double publish and the lost ack, there could be several), every attempt hits the unique-constraint violation at the `processed` insert and skips the effect. The balance remains 5000, forever correct.

**Outcome.** Despite the event being *published twice* (relay crash) and *delivered multiple times* (lost ack redelivery), the balance was credited *exactly once* (5000, not 10000 or 15000). This is effectively-once: at-least-once delivery underneath (nothing lost — the relay guaranteed publication, the broker guaranteed delivery), idempotent processing on top (nothing double-counted — the unique constraint neutralized every duplicate). Trace the counterfactual where the consumer is *not* idempotent: at t=6 it would credit another 5000 (balance 10000), and every further duplicate would add more. The entire difference is the `processed` unique constraint and the atomic transaction — a few lines standing between a correct ledger and a corrupt one.

Tally the counts to make the effectively-once claim precise, in the language of §6.1's diagram. The message was *published* twice (t=1 and t=3) and *delivered* at least twice (t=4 and t=6, plus possibly more from the lost ack). Yet the *effect* — crediting the balance — fired exactly once (t=4 only; every other attempt hit the unique-constraint skip). Publish count ≥ 2, delivery count ≥ 2, effect count = 1. That gap between delivery count and effect count is the entire achievement of the design: it does not prevent duplicates from being published or delivered — that is impossible — it prevents them from having an *effect*. Effectively-once is defined by the effect count, and here it is exactly 1, which is all that a correct ledger requires.

**A second trace — the poison message and DLQ.** Suppose a malformed `msg-bad` arrives that always fails processing. Delivery #1: consumer tries, `processAndPersist` throws a permanent error, consumer nacks (does not ack). The broker redelivers. Delivery #2: same failure, nack. This would loop forever, blocking the queue — except the consumer tracks `redelivery_count`. On delivery #4 (say `MAX_ATTEMPTS=3`), the consumer publishes `msg-bad` to the dead-letter queue and *acks* it on the main queue. The main queue is now unblocked and proceeds; `msg-bad` waits in the DLQ for a human to inspect. No data is lost (it is in the DLQ), and no outage occurs (the main queue flows). This traces the §5.9 loop and shows why bounded retries plus DLQ are essential companions to at-least-once.

Notice the deliberate distinction in how the consumer *acks* in these two traces. For the good message, it acks only after the durable effect — so a crash before the ack causes a safe redelivery. For the poison message, it acks *after moving the message to the DLQ* — so the ack signals "I have taken responsibility for this message (by parking it), remove it from the main queue," not "I processed it successfully." In both cases the ack means "this message is durably handled and need not be redelivered on the main path," but "handled" means "effect applied" for the good message and "safely parked for later" for the poison one. Getting this ack semantics right — never acking a message you have neither processed nor parked — is what keeps the pipeline both lossless (nothing acked-and-dropped) and unblocked (nothing looping forever).

---

## 7c. Real-world case studies

Theory becomes convincing when it drives systems that matter. Each case maps to a concept in this file; try to name it before reading. The five cases share a striking pattern: every one either *implements* the effectively-once construction (at-least-once + dedup) or *depends on* it, and every one is *honest about the boundary* within which its guarantee holds. That recurrence across Kafka, Stripe, microservice outboxes, AWS SQS, and event sourcing is the strongest evidence that effectively-once — not exactly-once delivery — is the real, industry-wide answer to reliable messaging. As you read, note especially where each system draws its boundary and what it asks *you* to do beyond that boundary.

### Case study 1 — Kafka's "exactly-once semantics" (and its fine print)

Apache Kafka famously added "exactly-once semantics" (EOS) in version 0.11, and it is a masterclass in what exactly-once *effect* means and does not mean. Kafka achieves it *within Kafka* through two mechanisms: an **idempotent producer** (each producer gets an ID and each message a sequence number, so the broker dedups producer retries) and **transactions** (a producer can atomically write to multiple partitions and commit consumer offsets in the same transaction, so a read-process-write loop is effectively-once). This is genuine and valuable — but it is scoped to *Kafka-to-Kafka* processing. The moment your consumer's effect leaves Kafka — writing to an external database, calling a payment API — Kafka's EOS no longer covers it, and you must add your own idempotency (the inbox pattern) at that boundary. Kafka's EOS is exactly the "at-least-once + dedup within a boundary" construction of §1.4, implemented superbly but honestly bounded. It is the clearest industrial demonstration that exactly-once effect is achievable *within a boundary* and must be re-established at every boundary the effect crosses.

The idempotent-producer mechanism specifically is worth studying because it is the outbox/inbox insight applied at the transport level. Each producer is assigned a unique producer ID, and each message it sends within a partition carries a monotonic sequence number. The broker remembers the last sequence number it accepted per producer per partition, so a *retried* message (same producer ID, same sequence) is recognized as a duplicate and silently dropped by the broker rather than appended twice. This is dedup-by-stable-identity (§1.6) implemented in the broker: the producer ID plus sequence number is the stable identity, and the broker's per-producer high-water mark is the dedup store. It neatly solves the "producer retries create duplicates in the log" problem — but note it solves it only *up to the log*; what a *consumer* does with the logged message, especially outside Kafka, is a separate boundary needing separate idempotency.

### Case study 2 — Stripe, idempotency keys, and payment safety

Stripe (also a case study in file 01) is the canonical example of effectively-once at an *external* boundary. Payments are the archetypal non-idempotent effect — you must charge a card exactly once — and the network's at-least-once reality (clients retry on timeout) means duplicates are guaranteed. Stripe's answer is the idempotency key: the client sends a stable key, Stripe records the result under it, and a retry with the same key returns the stored result rather than charging again. This is §5.5's idempotent consumer, exposed as a public API. What makes it instructive for *this* file is that it operates precisely where Kafka's EOS cannot help — across the boundary between the client's system and Stripe's — proving that effectively-once must be enforced by the party that owns the effect, using stable identity and dedup. No broker guarantee substitutes for it.

Stripe's implementation also illustrates the "store the result, not just the ID" refinement from §5.5. Because a payment API is request/response — the caller needs the charge ID back — Stripe stores the *full result* under the idempotency key, so a retry returns the identical response the original produced, not merely a "already done" acknowledgement. This lets the caller treat the retry as indistinguishable from the original success, which is exactly what a well-behaved idempotent API should do. And Stripe bounds the key's retention to 24 hours (§1.6's time-windowed dedup), covering every realistic retry while keeping the dedup store finite. Every design choice Stripe made maps to a principle in this file, which is why it is such a valuable case study: it is effectively-once, at an external boundary, with result-storing and time-windowing, all done correctly and documented honestly.

### Case study 3 — The transactional outbox in microservice architectures

The outbox pattern is now standard in event-driven microservices, and tools like Debezium operationalize it via change-data-capture (CDC). The pattern: a service writes business state and an outbox row in one local transaction (no dual-write bug); a CDC connector *tails the database's transaction log*, reads new outbox rows, and publishes them to Kafka. This is §5.6's outbox with the relay implemented as log-tailing rather than polling, which is more efficient and lower-latency. It has become the de facto solution to the dual-write problem across the industry precisely because, as §1.9 argued, there is no crash-safe way to write to a database and a broker separately — so you write only to the database and let a reliable relay bridge to the broker. Every team that adopts it is cashing in the delivery-semantics insight that cross-system atomicity is impossible but single-system atomicity plus at-least-once relay is achievable.

The CDC-based relay is especially elegant because it *reuses the database's own durability machinery* — the transaction log that the database already maintains for its own crash recovery. Instead of adding a separate polling process that queries an outbox table, the CDC connector reads the log the database is already writing, so there is essentially no additional write cost and the latency is near-real-time. It also means the outbox events are captured in exactly the commit order of the transactions, giving natural ordering. The trade-off is operational coupling to the database's log format and the CDC infrastructure, which is why simpler systems still prefer the polling relay. But at scale, the CDC approach demonstrates a deep principle: the most efficient reliable relay is often the one that piggybacks on durability the system already provides rather than building its own.

### Case study 4 — AWS SQS standard vs. FIFO queues

Amazon's SQS offers two queue types that are a living illustration of the delivery-semantics ladder. **Standard queues** provide at-least-once delivery with *no* ordering guarantee and best-effort ordering — maximum throughput, but you *will* see duplicates and reordering, so your consumers must be idempotent and order-independent. **FIFO queues** provide "exactly-once processing" *within a 5-minute deduplication window* and strict per-message-group ordering — at the cost of much lower throughput. The FIFO "exactly-once" is exactly the time-windowed dedup of §1.6 and §4.3: it remembers message IDs for five minutes and drops duplicates within that window, which covers the realistic case (retries arrive within seconds) while bounding storage. AWS's documentation is refreshingly honest that this is scoped and time-bounded — a real-world confirmation that even "exactly-once" queue features are the effectively-once construction with explicit limits, not magic.

The contrast between the two queue types is itself the lesson: AWS makes you *choose* your point on the throughput-versus-guarantee trade-off explicitly, rather than pretending one queue can be both maximally fast and maximally safe. Standard queues buy throughput by shedding ordering and exactly-once; FIFO queues buy ordering and windowed dedup by capping throughput (historically a few thousand messages per second per group versus effectively unlimited for standard). This explicit fork embodies the §9.7 principle of matching the guarantee to the message: route high-volume, loss-and-order-tolerant traffic to standard queues and order-and-dedup-sensitive traffic to FIFO queues. The very existence of two queue types is AWS acknowledging that no single delivery semantic serves all workloads — the same conclusion this file reaches from first principles.

### Case study 5 — Event sourcing and the replay requirement

Event-sourced systems (used in finance, e-commerce, and audit-heavy domains) store the *sequence of events* as the source of truth and derive current state by replaying them. This architecture makes delivery semantics existential rather than incidental: because state is *rebuilt* by replaying events, every event handler *must* be idempotent (a replay applies each event again) and the event log *must* be at-least-once with strict per-aggregate ordering (missing or reordered events corrupt the derived state permanently). The replay requirement turns the effectively-once discipline from a nice-to-have into a hard constraint: a handler that double-applies on replay, or a log that loses an event, does not cause a transient glitch but *permanently* corrupts the reconstructed state. Event sourcing is thus the domain where the lessons of this file are least optional — it is delivery-semantics discipline elevated to an architectural foundation, and it works only because idempotent, ordered, at-least-once processing makes replay safe.

The *replay* capability that event sourcing depends on is itself a delivery-semantics feature that file 03 develops: because the event log is durable and replayable (unlike a queue that deletes consumed messages), you can rebuild any projection from scratch by re-reading the log from the beginning. This is enormously powerful — you can add a new projection, fix a bug in an existing one, or recover from corruption simply by replaying — but it is *only safe if every handler is idempotent*, because replay re-delivers every event. Event sourcing thus turns idempotency from a defense against occasional duplicates into a foundational requirement enabling replay, which is a large part of the architecture's value. The lesson generalizes: idempotency is not merely damage control; it is what makes replay, reprocessing, and recovery possible at all.

Event sourcing also sharpens the non-determinism caveat from §1.7b in a memorable way. Because a projection is rebuilt by replaying the *entire* history, any event handler that consults *external, mutable* state during processing will produce a *different* projection on replay than it did originally — a silent corruption that appears only when you rebuild. The event-sourcing discipline therefore insists that events be *self-contained*: every input the handler needs must be captured *in the event* at the time it was recorded, so replay is perfectly deterministic. "Store the decision, not the inputs to the decision" is the mantra — an event should record what happened (the price charged), not a reference to look up what the price *is now*. This is the strongest possible statement of the §1.7b lesson, and event-sourced systems that violate it discover, painfully, that their "immutable history" produces different answers each time they replay it.

---

## 8. Common pitfalls & gotchas

The mistakes below are ordered roughly from most common to most subtle. Nearly every one produces silent data loss or corruption rather than a crash — which is exactly what makes delivery-semantics bugs so dangerous. Notice how many trace to two roots: acking at the wrong time, and forgetting that at-least-once guarantees duplicates.

As with file 01, the defining characteristic of these bugs is *silence*. A lost message logs nothing; a duplicate charge logs two successes; a reordering produces plausible-but-wrong state. None of them crashes, none throws, none pages an on-call engineer at the moment of failure. They surface later — as a reconciliation discrepancy, a customer complaint, a corrupted projection — long after the causal event, when diagnosis is hardest. This is why prevention (idempotency, correct ack timing, atomic dedup) so dominates over detection here: by the time you could detect a delivery-semantics bug, the damage is done and often irreversible. Read each pitfall as "a silent corruption I will prevent by design," not "an error I will catch at runtime."

1. **Acking before durable processing.** Acking on receipt (or via auto-ack) before the effect is durably persisted silently converts at-least-once into at-most-once and loses work on a crash. Ack only after durable success.

2. **At-least-once with a non-idempotent consumer.** Because at-least-once *guarantees* occasional duplicates, a consumer that applies effects on every delivery *will* double-process. Always pair at-least-once with idempotent, deduplicating processing.

3. **Regenerating the message ID on retry.** Dedup requires a *stable* ID reused across all copies of a message. Generating a fresh ID per attempt makes duplicates undeduplicatable — the same bug as a fresh idempotency key per retry.

4. **Check-then-act dedup race.** A separate "if not seen, process and record" has a window where two concurrent duplicates both pass the check. Fuse dedup and effect into one transaction (unique constraint / inbox pattern).

5. **Trusting "exactly-once" across a boundary it doesn't cover.** A broker's exactly-once applies within its own scope; effects that leave the broker (external DB, payment API) need your own idempotency. Re-establish effectively-once at every boundary the effect crosses.

6. **Dual-write (DB then publish) without an outbox.** Writing to the database and the broker in two steps has a crash window producing phantom or lost events. Use the transactional outbox to make the write atomic.

7. **Assuming global ordering from a scoped guarantee.** "Ordered" almost always means per-sender, per-partition, or per-key — not global. Two messages in different partitions have no order. Design keys so must-be-ordered events share a scope.

8. **Ignoring reordering under retries.** Retries reorder messages even on nominally FIFO channels. Order-sensitive processing must either block behind failures or use per-key sequencing that tolerates reorder.

9. **No dead-letter handling.** A poison message under at-least-once is redelivered forever, blocking the queue. Bound retries and route exhausted messages to a DLQ.

10. **Unbounded retries without backoff/jitter.** Redelivery of a failing message can flood a struggling dependency (retry storm). Use exponential backoff with jitter and a max attempt count.

11. **Unbounded dedup storage.** Remembering every processed ID forever bloats storage and slows lookups. Use time-windowed dedup, exploiting that duplicates arrive close together.

12. **Coarse cumulative ack over fine-grained processing.** Acking a whole batch up front, then processing item by item, loses un-processed items on a crash. Ack granularity must match processing granularity.

13. **Dedup incompatible with ordering.** "Remember only the last ID" dedup breaks under reordering. Remember a *set* of processed IDs or a high-water mark plus exceptions.

14. **Treating a successful send as delivered.** A `send` returning nil means "handed to the transport," not "delivered." Do not stop retrying on send success; stop on *ack*.

15. **Outbox relay that marks sent before publishing.** If the relay marks a row sent before confirming the publish, a crash loses the event. Publish first, then mark sent (duplicates on crash are fine; loss is not).

16. **Idempotency that isn't concurrency-safe.** An idempotent effect that races with itself (two concurrent duplicates) can still double-apply unless the dedup is atomic (unique constraint). Test under concurrent redelivery.

17. **Forgetting that the DLQ is data.** Messages in a dead-letter queue represent unprocessed work; ignoring the DLQ is silent data loss deferred. Monitor and reprocess DLQ contents.

18. **Assuming idempotency covers non-deterministic effects.** If the effect depends on external state that changes (e.g., "apply today's exchange rate"), a replay may produce a *different* result even if dedup is correct. Capture the inputs in the message so replays are deterministic.

19. **Publishing events before the transaction commits.** Publishing an event inside a transaction that later rolls back emits an event for a change that never happened — a phantom. The outbox avoids this by making the event part of the same transaction, published only after commit by the relay.

20. **Confusing "delivered" with "processed."** A broker's delivery ack means "the consumer received it," not "the consumer successfully processed it." If you treat delivery as processing, a consumer that receives-then-crashes looks done but did nothing. Base your reasoning on *processing* acks (after durable effect), not transport-level receipt.

A closing observation: notice how many pitfalls reduce to the same root causes — acking at the wrong time, forgetting duplicates are guaranteed, and treating a scoped guarantee as global. If you defend against just those three roots — ack after durable processing, always make consumers idempotent, and never assume ordering beyond the documented scope — you eliminate the large majority of real-world delivery-semantics bugs. The remaining pitfalls are refinements (dedup storage bounds, DLQ handling, non-determinism) that matter at scale but rarely cause the headline outages. Master the three roots first.

---

## 9. Best practices & when to use vs. not

Good delivery-semantics practice reduces to a few disciplines: choose the weakest semantic that meets your correctness requirement, always assume at-least-once and make consumers idempotent, and use the outbox/inbox to bridge systems atomically. The guidance below distills the file into actionable rules.

The guidance below is organized as decision lists because you consult it at decision points. Read it once in full, then return to the relevant list when designing a flow. The unifying principle beneath all of it is the file's central maxim: assume at-least-once, prefer a safe duplicate over an unsafe loss, and make every duplicate harmless through atomic idempotency. If you remember nothing else, remember to ask of every consumer "when does it ack, and is it idempotent?" and of every producer "does it publish events atomically with state via the outbox?"

### 9.1 Choose at-most-once when...
- Loss is genuinely acceptable and you can articulate why (metrics, telemetry, best-effort hints)
- Volume is high and the cost of reliability machinery outweighs the value of each message
- The data is quickly superseded (the next sample makes the lost one irrelevant)

### 9.2 Choose at-least-once (+ idempotent consumers) when...
- Loss is unacceptable (orders, payments, commands, replication) — i.e., almost always
- You can make processing idempotent (dedup by stable ID, or naturally idempotent effects)
- You are integrating with any durable broker (which almost all default to at-least-once)

### 9.3 Reach for effectively-once machinery (outbox/inbox) when...
- You must both update state and publish an event atomically (the dual-write case)
- The effect is high-stakes and non-idempotent by nature (money, ledgers, inventory)
- You need end-to-end guarantees across a database and a broker

### 9.4 Always
- **Assume at-least-once** regardless of broker claims; make consumers idempotent.
- **Ack only after durable processing**; never on receipt, never after in-memory-only work.
- **Attach a stable message ID** to every message, reused across retries, for dedup.
- **Fuse dedup with the effect** atomically (unique constraint / inbox) to avoid the check-then-act race.
- **Bound retries** with backoff + jitter and route exhausted messages to a DLQ.
- **Bound dedup storage** with a time window sized to your realistic retry horizon.
- **Choose partition/keys** so that must-be-ordered messages share an ordering scope.
- **Use the outbox** to publish events atomically with state changes; never dual-write.
- **Monitor the DLQ** as unprocessed work, not as a dumping ground to ignore.
- **Document each message flow's semantic** (delivery, ordering, idempotency requirement).

### 9.5 A decision checklist
Walking a short checklist at design time is the delivery-semantics equivalent of a preflight inspection: it catches the omissions that would otherwise become silent production failures. Because these bugs are silent and often irreversible, the few minutes spent on the checklist pay for themselves many times over.

When you design a message flow, walk this checklist. First, *can I tolerate loss?* If yes, at-most-once is cheapest. If no, at-least-once. Second, *is my effect idempotent, and if not, how will I make it so?* Stable ID + dedup, or a naturally idempotent operation. Third, *must I publish an event atomically with a state change?* If yes, outbox. Fourth, *does order matter, and at what scope?* Choose keys accordingly. Fifth, *what happens to a poison message?* Bounded retries + DLQ. Sixth, *how will dedup storage stay bounded?* Time window. Answering these six before coding prevents nearly every pitfall in §8.

### 9.6 Reading the guarantees back
After wiring a flow, verify the guarantees hold under failure by *reasoning*, not just testing. Ask: if the consumer crashes after processing but before ack, is the effect re-applied safely (idempotent)? If the ack is lost, does the redelivery cause a double effect (it must not)? If the producer crashes between state write and publish, is there a phantom/lost event (outbox prevents it)? If a message is a poison, does the queue stall (DLQ prevents it)? Walking these failure cases on paper is the delivery-semantics equivalent of a proof, and it catches the silent bugs that testing the happy path never will.

### 9.7 Match the guarantee to the message, not the system
A frequent over-simplification is choosing one delivery semantic for an *entire system*. In reality, different message types in the same system warrant different guarantees, and forcing them all to one setting either over-pays or under-protects. Best-effort telemetry from that same service can ride an at-most-once path (cheap, loss-tolerant), while its payment events need the full effectively-once treatment (outbox + inbox). Segregating message types by their correctness requirement — and applying the appropriate, differently-priced guarantee to each — is more efficient and more correct than a one-size-fits-all choice. The discipline is to ask, *per message type*, "what is the cost of losing this? of duplicating its effect?" and let the answers pick the semantic.

### 9.8 Make idempotency a default, not an afterthought
The most robust organizations bake idempotency into their *infrastructure* rather than leaving it to each consumer's author. A shared consumer framework that requires a message ID, records it in an inbox table, and applies the handler's effect in the same transaction makes effectively-once the *default* behavior — an engineer would have to work to *avoid* it. This mirrors file 01's advice to wrap RPCs in a library that supplies deadlines and idempotency by default. Because the failure mode (double-processing) is silent and the correct pattern is mechanical, encoding it once in shared infrastructure is far safer than trusting every consumer author to remember it. Make the right thing automatic; make the wrong thing require conspicuous effort.

---

## 10. Glossary

The terms below recur across messaging systems and papers. Attach a concrete failure scenario to each; a term you can only recite but not situate is not yet yours. Pay particular attention to the trio of at-most-once, at-least-once, and effectively-once, and to the outbox/inbox pair — these five terms carry most of the file's practical weight, and fluency with them is most of what "understanding delivery semantics" means in practice.

| Term | Definition |
|---|---|
| **Delivery semantic** | The guarantee about how many times a message is delivered/processed under failure |
| **At-most-once** | Zero or one delivery; may lose, never duplicates |
| **At-least-once** | One or more deliveries; never loses, may duplicate |
| **Exactly-once (delivery)** | Precisely one delivery; impossible over a lossy channel |
| **Exactly-once (effect) / effectively-once** | The *effect* occurs once despite multiple deliveries; achievable via at-least-once + dedup |
| **Acknowledgement (ack)** | Receiver signal that a message was received/processed, letting the sender stop retrying |
| **Negative ack (nack)** | Signal that a message could not be processed; triggers redelivery or DLQ |
| **Auto-ack** | The client library acks on your behalf (often on receipt) — dangerous if before processing |
| **Manual ack** | The application acks explicitly, after processing — the safe default |
| **Cumulative ack** | Ack everything up to offset N at once — efficient but coarse |
| **Idempotency** | Property that repeating an operation has the same effect as doing it once |
| **Deduplication** | Recognizing and discarding already-processed messages |
| **Stable message ID** | A unique ID identical across all copies (including retries) of a message |
| **Dual-write problem** | The impossibility of atomically writing to two systems (DB + broker) |
| **Transactional outbox** | Writing state + outbound event in one DB transaction, relayed asynchronously |
| **Inbox / idempotent consumer** | Recording message ID + effect in one transaction to dedup atomically |
| **Dead-letter queue (DLQ)** | A side channel for messages that repeatedly fail processing |
| **Poison message** | A message that always fails processing, blocking the queue if not dead-lettered |
| **Two Generals' Problem** | The impossibility of certain agreement over a lossy channel; root of exactly-once impossibility |
| **Ordering guarantee** | The promise about the order in which messages are delivered (none/FIFO/per-key/total) |
| **Retry storm** | A synchronized flood of retries that amplifies or sustains an outage |
| **Time-windowed dedup** | Remembering message IDs only for a bounded recent period |
| **Change-data-capture (CDC)** | Tailing a database's transaction log to relay changes (e.g., outbox rows) |
| **Idempotent producer** | A producer whose retries are deduplicated by the broker (Kafka) |

---

## 11. Further reading

- **Kleppmann (2017), *Designing Data-Intensive Applications*, Chapter 11 ("Stream Processing") and Chapter 9** — The definitive treatment of delivery guarantees, exactly-once, and the outbox idea.
- **The Two Generals' Problem** (Akkoyunlu, Ekanadham & Huber, 1975; popularized by Gray) — The foundational impossibility result.
- **Confluent, "Exactly-Once Semantics in Apache Kafka"** — Honest, detailed explanation of what Kafka's EOS does and does not cover.
- **Chris Richardson, *Microservices Patterns*** — The transactional outbox and saga patterns in depth.
- **Pat Helland, "Life Beyond Distributed Transactions: An Apostate's Opinion"** — Why cross-system atomicity is impractical and what to do instead (idempotency, at-least-once).
- **Pat Helland, "Idempotence Is Not a Medical Condition"** — A classic on designing idempotent operations.
- **AWS SQS documentation, "At-Least-Once Delivery" and "FIFO Queues"** — A concrete, honest vendor description of the semantics ladder.
- **Debezium documentation, "Outbox Event Router"** — CDC-based outbox in practice.

A few notes on using this list. Read *DDIA* Chapters 9 and 11 first — Kleppmann's treatment of delivery guarantees and the outbox is the clearest single source. The Two Generals' Problem is short and worth reading in the original spirit; it permanently cures the "just add one more ack" instinct. Pat Helland's two essays are wise, readable, and full of hard-won practical judgment about idempotency and living without distributed transactions — they pair perfectly with the outbox sections here. The Confluent and AWS docs are valuable precisely because they are honest about the scope and limits of their "exactly-once" features, which is exactly the literacy this file aims to build. For hands-on reinforcement, build the pipeline in §7 and attack it with a lossy, duplicating channel.

A note on order of study: if you are new to the topic, do not start with the vendor "exactly-once" documentation, because it will confuse you until you have the delivery/effect distinction firmly in hand. Start with the impossibility (Two Generals') and the effectively-once construction (DDIA, this file), *then* read the vendor docs — at which point their careful qualifications ("within Kafka," "within a window") will read as sensible honesty rather than confusing fine print. The right sequence is theory first, then implementation, then vendor specifics; reversing it tends to leave engineers with the misconception that exactly-once delivery is a solved product feature rather than an impossibility worked around.

---

## 12. Test your understanding

Work these without looking back first, then check yourself. Difficulty increases from conceptual to interview to advanced. The struggle to articulate an answer is where the learning happens. The conceptual questions test whether you have internalized the impossibility and the effectively-once escape; the applied questions test whether you can diagnose and fix real duplication and ordering bugs; the interview questions rehearse the design explanations you would give aloud; and the advanced question stretches toward the impossibility proof itself. Resist peeking until you have committed to an answer.

The single highest-value question to be able to answer fluently is the first conceptual one — the delivery-versus-effect distinction — because everything else in the file follows from it. If you can explain to a skeptical colleague why exactly-once delivery is impossible and how effectively-once nonetheless achieves the outcome they want, you have the conceptual core; the rest is application.

### Conceptual questions
1. Why is exactly-once *delivery* impossible, but exactly-once *effect* achievable?

<details><summary>Answer</summary>
Exactly-once delivery is impossible because the sender can never be certain a message arrived (the ack can be lost — the Two Generals' Problem), so it must choose between never resending (risking loss) and resending until acked (risking duplicates); there is no third option at the delivery level. Exactly-once *effect* is achievable by combining at-least-once delivery (retry until acked, so nothing is lost) with idempotent, deduplicating processing (so duplicates produce no additional effect). The message may be delivered many times, but its effect occurs once.
</details>

2. How does the *timing* of an acknowledgement determine whether you have at-most-once or at-least-once?

<details><summary>Answer</summary>
If the receiver acks *before* durably processing, a crash after the ack but before the work loses the message — at-most-once. If it acks *after* durable processing, a crash before the ack causes a redelivery — at-least-once (with possible duplicates). The ack's position relative to the durable write is the choice between the two semantics; there is no ack timing that yields exactly-once.
</details>

3. What is the dual-write problem, and why can't you fix it by just reordering the two writes?

<details><summary>Answer</summary>
The dual-write problem is the need to atomically write to two systems (a database and a message broker) that share no transaction. Any ordering has a fatal crash window: DB-then-publish can crash leaving an order with no event; publish-then-DB can crash leaving an event with no order. Reordering just moves the window; it never removes it, because the two writes are not atomic across the systems. The outbox pattern fixes it by writing both to the *one* database in a single transaction and relaying asynchronously.
</details>

4. Why must a message ID be stable across retries for deduplication to work?

<details><summary>Answer</summary>
Deduplication recognizes duplicates by comparing IDs; a duplicate must carry the *same* ID as the original for the consumer to identify it. If the ID is regenerated on each retry, every copy looks like a new message and dedup cannot catch any of them — the same failure as generating a fresh idempotency key per attempt. The ID must be assigned once, before the first send, and reused on every retry.
</details>

### Applied questions
5. Your consumer uses "if ID not in seen-set, process and add to set." Under what condition does this double-process, and how do you fix it?

<details><summary>Answer</summary>
It double-processes when two duplicates arrive concurrently: both check the set (neither present), both pass, both process, both add — a check-then-act race. Fix by fusing dedup with the effect in one transaction: insert the ID under a unique constraint *and* apply the effect atomically, so the database serializes the two and one hits the unique-constraint violation and skips (the inbox pattern).
</details>

6. A broker advertises "exactly-once." Your consumer charges a card via an external API. Is your charge safe from duplication? Why or why not?

<details><summary>Answer</summary>
Not necessarily. The broker's exactly-once applies within its own boundary; the external charge is *outside* it. On a consumer crash-and-redeliver, the charge API could be called twice despite the broker's guarantee. You must add your own idempotency at the external boundary (an idempotency key on the charge API, or an inbox record that gates the charge). Exactly-once effect must be re-established at every boundary the effect crosses.
</details>

7. You need to process account events in order, at-least-once, effectively-once. Sketch a design.

<details><summary>Answer</summary>
Partition messages by account ID so all events for one account share a partition and are delivered in per-partition order. Assign each account's events a monotonic sequence number. Have a single consumer process each partition sequentially in offset order. On each message, if its sequence ≤ the last applied for that account, skip (duplicate/stale); otherwise apply the effect and record the new last-applied sequence in the *same* transaction (atomic idempotent update). This gives per-account order (single sequential consumer, shared partition), no loss (at-least-once), and exactly-once effect (sequence-based idempotent dedup).
</details>

### Interview questions
8. Design an order-placement flow that reliably updates the order database and notifies a shipping service, surviving crashes at any point.

<details><summary>Answer</summary>
Use the transactional outbox: in one DB transaction, insert the order row and an outbox row describing an `OrderPlaced` event (with a stable message ID). Commit atomically — no dual-write window. A relay (polling or CDC) reads unsent outbox rows and publishes them to the broker at-least-once, marking each sent (publish before mark, so a crash republishes rather than loses). The shipping service consumes idempotently: record the message ID under a unique constraint and apply the effect in one transaction, so duplicates are neutralized. Bound retries and use a DLQ for poison messages. Net result: order and notification are consistent under any crash, delivery is at-least-once, and processing is effectively-once.
</details>

9. Explain, with the ack timing, why "auto-ack on receipt" is dangerous, and when it is acceptable.

<details><summary>Answer</summary>
Auto-ack on receipt acks before the message is processed, so a crash between ack and processing loses the message — silently converting your intended reliability into at-most-once. It is acceptable only when loss is genuinely tolerable (metrics, best-effort telemetry). For anything that must not be lost, use manual ack after durable processing.
</details>

### Advanced / stretch questions
10. Prove that no finite protocol guarantees exactly-once delivery over a lossy channel, and explain what this implies for system design.

<details><summary>Answer</summary>
By the Two Generals' argument: suppose a finite protocol achieves exactly-once. Consider its last message. Either the protocol succeeds without that message arriving (then it was unnecessary — remove it and repeat the argument) or it requires that message to arrive (then, since the message may be lost, the protocol fails when it is lost — contradiction). Induction removes all messages, absurdly leaving a no-communication protocol that achieves delivery. Hence no finite protocol works. Implication: stop pursuing exactly-once delivery; instead build at-least-once delivery plus idempotent, deduplicating processing (effectively-once), and re-establish idempotency at every boundary an effect crosses.
</details>

---

## 13. Hands-on exercises

Reading builds recognition; implementing builds understanding. Do these in Go (primary) or Python, run concurrency code under `-race`, simulate crashes and duplicates, and treat surprises as puzzles. The exercises progress from observing raw loss and duplication to building a full effectively-once pipeline with ordering and dead-lettering, and each note explains why it mirrors real production practice. The single most valuable habit these exercises build is *deliberately injecting the failures* — dropping acks, duplicating messages, crashing between steps — because delivery-semantics correctness is defined entirely by behavior under failure, and a test that only exercises the happy path proves nothing about the guarantees that matter.

### Exercise 1 — Starter: observe at-most-once loss
Build a sender that fires messages over a channel that drops 10% at random, with no acks or retries. Send 1000 messages and count how many the receiver got. Confirm loss ≈ 10%. Then add an ack + retry loop and confirm loss drops to zero (but count how many duplicates appear).

*Why this matters:* seeing at-most-once lose messages and at-least-once introduce duplicates makes the two semantics viscerally real. The exercise proves that reliability and duplication are two sides of the same coin — you cannot get no-loss without accepting duplicates, exactly as the Two Generals' argument predicts.

### Exercise 2 — Intermediate: idempotent consumer with a unique constraint
Implement `apply_idempotent` (§5.5/§5.8) backed by SQLite. Feed it a stream where each message appears 1–3 times (random duplicates). Assert the effect (a per-key balance) is applied exactly once per distinct message ID. Then run duplicates *concurrently* (goroutines/threads) and confirm — with `-race` — that the effect is still exactly-once, demonstrating the unique constraint closes the check-then-act race.

*Why this matters:* this is the heart of effectively-once. Building it and proving it correct under concurrent duplicates teaches why the atomic unique-constraint approach beats a separate check-then-act dedup, and it is the exact pattern you will reach for in production.

### Exercise 3 — Intermediate: transactional outbox + relay
Implement the outbox (§5.6): write a business row and an outbox row in one transaction, and a relay that publishes unsent rows and marks them sent. Inject a crash between "publish" and "mark sent" and confirm the relay republishes on restart (a duplicate) rather than losing the event. Pair it with the idempotent consumer from Exercise 2 and confirm the end-to-end effect is exactly-once despite the relay's duplicates.

*Why this matters:* this exercise makes the dual-write problem and its outbox solution concrete. Watching the atomic transaction prevent phantom/lost events, and the idempotent consumer neutralize the relay's duplicates, cements the end-to-end effectively-once pipeline that is the file's crown jewel.

### Exercise 4 — Advanced: dead-letter queue and bounded retries
Extend your consumer with a redelivery counter, exponential backoff with jitter, and a dead-letter queue. Inject a poison message that always fails and confirm that (a) it does not block other messages and (b) after MAX_ATTEMPTS it lands in the DLQ while the main queue keeps flowing. Then add a "reprocess DLQ" path that fixes the poison and re-injects it.

*Why this matters:* poison messages and retry storms are among the most common real-world messaging outages. Building bounded retries + DLQ teaches the operational discipline that keeps an at-least-once pipeline healthy, and the reprocess path shows why the DLQ is *data to be handled*, not a place to forget messages.

### Exercise 5 — Project: an effectively-once event pipeline with ordering
Build a small end-to-end system: a producer using the outbox, a simulated broker with configurable loss/duplication/reordering, and a consumer that (a) processes per-key events in order using a monotonic sequence, (b) is idempotent via the inbox pattern, and (c) dead-letters poison messages. Drive it with a deterministic, seeded fault schedule (per the repo's simulation conventions) and assert, across many seeds, that every account's final balance is correct and every event was applied exactly once in order. Measure throughput as you tighten ordering constraints.

*Why this matters:* this capstone integrates every idea in the file — at-least-once, ack timing, dedup, outbox, inbox, ordering, DLQ — into a system you could defend in a design review. The deterministic fault injection is the professional way to *prove* delivery-semantics correctness rather than hope for it, and measuring the throughput cost of stronger ordering makes the trade-offs of §4.5 tangible.

---

## 14. Common misconceptions

Each misconception below trips up even experienced practitioners because a half-truth is more dangerous than an obvious falsehood. Read slowly; if a "wrong" version sounds reasonable, that is the belief most worth correcting. The recurring root of all five is the same: an over-optimistic reading of what a messaging system guarantees, whether that is "exactly-once delivery exists," "a queue makes things reliable automatically," or "ordered means globally ordered." Correcting these beliefs is largely a matter of replacing optimism with the precise, failure-first understanding this file has developed.

### Misconception 1: Exactly-once delivery is achievable with the right technology
- ❌ **Wrong:** A good enough broker or protocol can deliver each message exactly once.
- ✅ **Right:** Exactly-once *delivery* is logically impossible over a lossy channel (Two Generals'). What is achievable is exactly-once *effect* via at-least-once delivery plus idempotent, deduplicating processing. Any "exactly-once" product means, at best, effectively-once within a bounded scope.

### Misconception 2: Using a message queue makes delivery reliable automatically
- ❌ **Wrong:** Once I put a queue in the middle, messages are safely delivered without further thought.
- ✅ **Right:** The queue's guarantee depends on ack timing and configuration, and is almost always at-least-once — which *guarantees* duplicates. Reliability requires acking after durable processing *and* idempotent consumers. A queue used carelessly (auto-ack, non-idempotent consumer) loses or double-processes messages.

### Misconception 3: At-least-once duplicates are rare edge cases
- ❌ **Wrong:** Duplicates under at-least-once almost never happen, so I can mostly ignore them.
- ✅ **Right:** At-least-once *guarantees* duplicates will occur (whenever an ack is lost, which is routine at scale). A non-idempotent consumer is therefore not at risk but *certain* to double-process eventually. Duplicates are a designed-in property, not an anomaly.

### Misconception 4: If my operation is idempotent, I'm safe from all duplication problems
- ❌ **Wrong:** Idempotency alone fully protects me.
- ✅ **Right:** Naive idempotency (check-then-act) has a concurrency race where two simultaneous duplicates both slip through. True safety requires the dedup and the effect to be *atomic* (unique constraint / inbox pattern). Also, idempotency must hold across the *specific boundary* the effect touches, and non-deterministic effects can still diverge on replay.

### Misconception 5: Ordering is guaranteed globally if the system says it's "ordered"
- ❌ **Wrong:** An "ordered" queue delivers all messages in a single global order.
- ✅ **Right:** Ordering is almost always *scoped* — per sender, per partition, or per key — not global. Messages in different partitions have no order relative to each other, and retries can reorder even within a scope. You must design keys so that must-be-ordered messages share an ordering scope.

---

## 15. Summary and connections

Delivery semantics are the precise contracts a messaging system makes about how many times a message is delivered and processed under failure. The three canonical semantics — at-most-once (may lose), at-least-once (may duplicate), exactly-once (the ideal) — sit on a safety/liveness trade-off, and the central, liberating fact of the file is that exactly-once *delivery* is impossible (Two Generals') while exactly-once *effect* — effectively-once — is achievable by combining at-least-once delivery with idempotent, deduplicating processing. Everything else follows from this: ack after durable processing to get at-least-once; attach stable IDs and dedup atomically to neutralize the resulting duplicates; use the outbox to publish events atomically with state changes; use the inbox to consume idempotently; bound retries and dead-letter poison messages; and design keys so that must-be-ordered messages share a scope.

If you take away a single organizing principle, let it be this: *assume at-least-once, and make duplicates harmless.* Stop chasing exactly-once delivery — it does not exist — and instead invest in the achievable goal of exactly-once effect. Once you accept that duplicates *will* arrive, every design decision clarifies: your consumer must be idempotent, your dedup must be atomic, your acks must come after durable work, and your event publishing must be atomic with your state changes via the outbox. The impossibility result is not a defeat; it is a signpost that redirects effort from the impossible (perfect delivery) to the possible (harmless duplicates).

These ideas connect in every direction. Backward, they build on file 01's ambiguous timeout and idempotency keys — delivery semantics are what you get when you make idempotency a systematic contract rather than a per-call afterthought. They rest on Phase 2's ordering (logical clocks impose the order that delivery does not) and Phase 3's quorums (a quorum write is at-least-once delivery with a quorum ack rule). Forward, they underpin file 03's queues and streams (which *implement* these semantics, and whose "exactly-once" features are the effectively-once construction with explicit limits), file 04's broadcast (delivery-and-ordering guarantees generalized to one-to-many, up to consensus-equivalent atomic broadcast), and Phase 6's fault tolerance (retries, backoff, DLQ as survival mechanisms). Master this file and you can read any messaging system's guarantees, spot its dual-write bugs, and build pipelines that stay correct under the network's relentless loss, duplication, and reordering.

Step back and notice the small number of ideas doing all the work. The hazards are two — loss and duplication — plus their common root, the sender's inability to distinguish "message lost" from "ack lost." The moves are equally few — retry until acked (defeats loss), ack after durable processing (keeps crash windows on the safe side), stable message IDs with atomic dedup (defeats duplication), the outbox (atomic publish), the inbox (atomic consume), and bounded retries with a DLQ (contains poison). Nearly everything in the file is one of those moves defending against one of those hazards, composed to yield effectively-once. Once you see the file as this compact hazard-to-move mapping, its content collapses into a handful of principles you can carry into any system.

A final habit worth building is *guarantee arithmetic*: for any pipeline, write down what each stage guarantees and multiply the guarantees to derive the end-to-end property, exactly as §5.7 did (published-iff-written × at-least-once × applied-at-most-once = effectively-once). This compositional reasoning is how you gain confidence in a design *before* running it, and it scales to arbitrarily complex pipelines where testing every failure combination would be infeasible. Engineers who reason this way ship correct systems; engineers who only test the happy path ship systems that are correct until the first unusual failure. The arithmetic is the difference between hoping and knowing.

A final habit to cultivate: whenever you see a message flow, *say its semantic out loud* — "this is at-least-once, so the consumer must be idempotent; this ack comes after the durable write, good; this event is published via the outbox, so no dual-write bug; these must-be-ordered events share a key, good." This running commentary, applied to every flow you design or review, is the delivery-semantics equivalent of the failure-first habit from file 01, and it will catch the silent loss-and-duplicate bugs that no happy-path test ever will.

---

## 16. Notation / quick reference

Consistent vocabulary prevents confusion; the conventions used throughout this file are collected here.

- **Effect count** — the number of times a message's effect is applied: {0,1} at-most-once, {1,2,...} at-least-once, exactly 1 effectively-once.
- **Stable message ID** — a unique ID *m.ID* identical across all copies/retries of a message; the basis of dedup.
- **Ack / nack** — positive/negative acknowledgement; ack after durable processing for at-least-once.
- **Outbox** — a table written atomically with business state, relayed to the broker asynchronously.
- **Inbox** — a table (unique constraint on message ID) written atomically with the effect, for race-free dedup.
- **DLQ** — dead-letter queue; where poison messages are parked after bounded retries.
- **Ordering scope** — the boundary within which order is guaranteed (per-sender/partition/key); never assume global.
- **Effectively-once** — exactly-once effect via at-least-once delivery + idempotent atomic dedup.

**The three semantics in one line each.**
- At-most-once: fire and forget; may lose, never duplicates; for metrics.
- At-least-once: retry until acked; never loses, may duplicate; the workhorse.
- Effectively-once: at-least-once + atomic idempotent dedup; effect exactly once; for money.

**Quick decision rules.**
- Loss tolerable? → at-most-once. Not? → at-least-once + idempotent consumer.
- Must publish event with a state change? → transactional outbox.
- Consuming a non-idempotent effect? → inbox pattern (unique constraint + effect in one txn).
- Poison messages? → bounded retries + backoff/jitter + DLQ.
- Order matters? → partition by the key that must be ordered; use per-key sequence for dedup.
- "Exactly-once" broker claim? → verify the scope; still make consumers idempotent.

**The prevention-over-detection principle.** Because delivery-semantics failures are silent (loss and duplication produce no error at the moment they occur), and often irreversible (a loss leaves no trace; a duplicate charge is real money), the entire discipline emphasizes *preventing* the failure by design over *detecting* it at runtime. You cannot catch a lost message with a try/catch or a duplicate charge with an assertion after the fact; you must arrange, at design time, for loss and duplication to be impossible or harmless. This is why the file's advice is overwhelmingly about *construction* (ack timing, atomic dedup, outbox, inbox) rather than *monitoring* — though monitoring the DLQ and reconciling state remain valuable backstops. Design so the bug cannot occur; do not hope to notice it after it does.

**The one-line summary.** Exactly-once delivery is impossible, so assume at-least-once and make every duplicate harmless — ack after durable work, dedup atomically with the effect, publish via the outbox, consume via the inbox — and you get exactly-once *effect*, which is the only exactly-once that was ever real.

## 17. Quick self-assessment checklist

Before considering this topic mastered, confirm you can do each of the following from memory. If any is shaky, revisit the section in parentheses.

- Define the three delivery semantics and place them on the safety/liveness trade-off (§1.2–§1.4).
- Explain why exactly-once delivery is impossible and exactly-once effect is achievable (§1.4, §1.7).
- State how ack timing selects at-most-once vs. at-least-once (§1.5, §6.2).
- Describe the check-then-act dedup race and the atomic fix (§1.6, §5.4, §5.5, §6.4).
- Explain the dual-write problem and how the outbox resolves it (§1.9, §5.6, §6.3).
- Describe the inbox / idempotent-consumer pattern and why it is race-free (§5.5, §5.7).
- Explain why ordering is scoped and how retries disrupt it (§1.8, §4.5).
- Describe bounded retries and the role of the dead-letter queue (§5.9).
- Evaluate a broker's "exactly-once" claim critically, identifying its scope (§4.6, §7c).
- Sketch an end-to-end effectively-once pipeline (outbox + at-least-once + inbox) (§5.7, §7).
- Explain why "prefer a safe duplicate over an unsafe loss" is the guiding principle, and why loss is worse than duplication (§2.1).
- Perform "guarantee arithmetic": derive an end-to-end guarantee by composing per-stage guarantees (§5.7, §15).
- Explain why prevention dominates detection for delivery-semantics bugs (§8, §16).

If you can walk a colleague through every item with both a concrete failure story and the corresponding fix, you have achieved the "assume at-least-once, make duplicates harmless" fluency this file set out to build.

(End of file)
