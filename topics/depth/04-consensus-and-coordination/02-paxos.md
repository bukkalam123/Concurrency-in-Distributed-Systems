# 02 — Paxos

> **Mental model:** Think of Paxos as the rulebook for a committee of clerks who must agree on a single entry in a shared ledger, even though clerks fall asleep unpredictably, messages between them get lost or delayed, and there is no chairperson anyone fully trusts. The rulebook's genius is a two-step ritual: before a clerk may write a value, they must first *ask around* with a uniquely-numbered request slip ("I'm proposal #42 — has anyone already written something? and promise not to honor any slip numbered below 42"). Only after a *majority* of clerks promise does the clerk get to write — and crucially, if any promising clerk reveals they already saw an earlier written value, the proposing clerk must *abandon their own idea and write that earlier value instead*. This one humble rule — "adopt the highest already-accepted value you learn about" — is the entire reason Paxos never contradicts a decision once made. Everything else is bookkeeping to make that rule enforceable across sleepy clerks and lossy mail.

> **A second analogy:** Imagine buying a house at a chaotic auction where bids (proposal numbers) must be strictly increasing, the auctioneer (each acceptor) will only *hold* your bid if it is the highest they have seen, and a sale is final only when a *majority* of independent auctioneers are all holding *your* bid. If you arrive late with a low number, the auctioneers tell you "sorry, we're already holding bid #50, and by the way the value attached to #50 was *this*." The rules force you, the latecomer, to re-bid at a higher number but *for the same value* the auctioneers are already committed to — so no matter how many rounds of chaotic bidding occur, once a value has a majority behind it, every future round is compelled to carry that same value forward. Paxos is that auction, formalized until it is provably impossible for two different values to both "win."

### Prerequisites
- **The consensus problem** — agreement/validity/termination, FLP, quorum intersection, safety vs. liveness (Phase 4, file 01)
- Majority quorums and why any two majorities intersect
- Logical clocks / monotonic counters (for understanding ballot numbers)
- Message-passing over an unreliable, asynchronous network (loss, delay, reordering, duplication)
- Comfort reading Go and pseudocode for message handlers

### Builds toward
- **Raft** — a consensus algorithm designed to provide Paxos's guarantees more understandably
- **Multi-Paxos / replicated logs** — running Paxos per log slot to build a replicated state machine
- **Leader election & coordination services** — Chubby, Spanner, and other Paxos-based systems
- **Distributed locks & fencing** — where Paxos's ballot numbers reappear as fencing tokens
- **Atomic broadcast** — the total-order delivery that Multi-Paxos implements
- **Reconfiguration / membership change** — safely changing the set of acceptors mid-flight

Paxos occupies a peculiar place in the curriculum: it is simultaneously the *most important* consensus algorithm (it launched the field's practical era and underlies Chubby, Spanner, and countless systems) and the *most notoriously difficult to understand* (Lamport's original paper was so opaque it went unpublished for years, and its follow-up, *Paxos Made Simple*, is still routinely misread). This file's goal is to make Paxos genuinely *click* — not by hiding its subtlety, but by relentlessly connecting every mechanism back to the one thing it protects: the safety property that no two different values are ever decided. If you finish this file able to explain *why the prepare phase makes a proposer adopt the highest already-accepted value*, and *why quorum intersection makes that safe*, you will understand the beating heart of consensus, and Raft (next) will feel like a friendly repackaging of ideas you already own.

---

## 1. What is it?

### 1.1 Definition and scope

**Paxos** is a family of protocols for solving consensus — the problem, defined in file 01, of getting a group of processes to agree on a single value despite crashes and an asynchronous network. Invented by Leslie Lamport (described in his 1998 paper *The Part-Time Parliament*, clarified in the 2001 *Paxos Made Simple*), it was the first consensus algorithm proven correct under the realistic crash-fault, asynchronous model, and it earned Lamport the Turing Award. The core protocol, **basic (single-decree) Paxos**, agrees on *one* value; the practical extension, **Multi-Paxos**, chains many instances together to agree on a *sequence* of values — a replicated log — which is what real systems actually use.

The essential thing to hold onto is that Paxos is *not* magic and does *not* escape the FLP impossibility. It is safe *always* (it never violates agreement, no matter how badly the network misbehaves) but live only *conditionally* (it makes progress when a majority of acceptors are up and the network is stable enough for a proposer to complete two round-trips without being interrupted). This is exactly the "safety unconditional, liveness conditional" resolution of FLP from file 01, and Paxos is the canonical embodiment of it. When people say "Paxos solves consensus," they mean it solves it *the only way it can be solved* — with unconditional safety and conditional liveness under partial synchrony.

It is worth confronting Paxos's reputation head-on, because the fear surrounding it is itself an obstacle to learning it. Paxos has a well-earned reputation for being hard to understand, and there are real reasons: Lamport's original paper wrapped the algorithm in an extended allegory about a fictional Greek island's part-time parliament, which obscured the mechanics behind whimsy; the algorithm is described *minimally*, as a kernel with many unstated implementation choices, so two people reading the same paper can build genuinely different systems; and the crucial "adopt the highest accepted value" rule is stated so tersely that its necessity is easy to miss. But the *core* of Paxos is genuinely small — an acceptor with three fields and two guards, a proposer with two phases and one value-selection rule. This file's strategy is to make that small core vivid and to show that everything else (Multi-Paxos, reconfiguration, leases) is elaboration around it. Do not let the reputation intimidate you: the kernel is simpler than its fame suggests.

Another framing that helps: Paxos is best understood *backwards*, starting from the safety property it protects and asking "what mechanism is forced by the goal of never choosing two different values?" Approached forwards — "here are the messages, here is what each does" — the algorithm seems arbitrary. Approached backwards — "we must never contradict a chosen value; therefore a new proposer must *learn* any chosen value before proposing (Phase 1); therefore acceptors must *remember and report* what they accepted; therefore the proposer must *adopt* what it learns (adopt-highest rule); therefore any two quorums must overlap so the learning is guaranteed (majorities)" — every mechanism becomes a forced consequence of the safety goal. This backwards, goal-driven reading is the one that makes Paxos click, and it is the reading this file adopts throughout.

Paxos is defined in terms of three **roles** — proposer, acceptor, and learner — that a single physical process typically plays simultaneously. Keeping the roles conceptually distinct is the key to understanding the protocol, even though in code one server object usually implements all three. A **proposer** advocates for a value and drives the two-phase protocol; an **acceptor** is the "memory" of the system, voting on proposals and remembering what it has promised and accepted; a **learner** discovers which value was ultimately chosen. The safety of Paxos lives almost entirely in the acceptors' behavior and the rules constraining proposers; learners are passive observers.

It helps to be precise about what "chosen" (decided) means in Paxos, because it is subtle and central. A value is **chosen** when it has been *accepted* by a *majority of acceptors* for some proposal number. Crucially, no single node necessarily *knows* at the instant of choosing that the value is chosen — choosing is a *distributed fact* about the global state (a majority holds it), not a local event anyone observes atomically. Learners (and proposers) discover the chosen value *after the fact* by collecting acceptances. This gap between "chosen" (the value has a majority) and "learned" (someone knows it does) is a frequent source of confusion and a place where Paxos's subtlety hides.

A recurring theme, inherited from file 01 and sharpened here, is that the entire correctness of Paxos reduces to one invariant, which we will call **P2** (following Lamport's naming): *if a value v has been chosen, then every higher-numbered proposal that is chosen has value v.* Everything in the protocol — the two phases, the promises, the "adopt the highest accepted value" rule — exists solely to maintain P2. Once you see the whole algorithm as machinery in service of P2, its otherwise-baffling steps become inevitable. We will return to P2 repeatedly; it is the north star of this file.

### 1.2 The three roles in detail

**Proposers** initiate consensus. A proposer wants to get some value chosen (perhaps a client's command, or "I should be leader"). It cannot simply announce a value — it must run the two-phase protocol, and critically, it must be prepared to *abandon its own value* in favor of one it discovers is already partially chosen. A proposer picks a **proposal number** (also called a ballot number) that must be *unique to it* and *higher than any it has used before*, and drives the prepare and accept phases. Multiple proposers may be active at once (this is allowed and safe, though it can hurt liveness via "dueling proposers"), so proposers must be designed to coexist without ever causing two different values to be chosen.

**Acceptors** are the heart of Paxos — they are the fault-tolerant memory that makes safety possible. Each acceptor maintains a small amount of durable state: the highest proposal number it has *promised* to (call it `promisedNum`), and the highest-numbered proposal it has *accepted*, along with that proposal's value (`acceptedNum`, `acceptedValue`). An acceptor follows two simple rules: (1) it will *promise* to a prepare request only if the request's number exceeds any promise it has already made, and (2) it will *accept* a value only if it has not since promised to a higher number. These two local rules, enforced by a *majority* of acceptors, are what guarantee P2 globally. Acceptors are deliberately passive and dumb — they never initiate anything, they only respond — which is what makes them easy to reason about and hard to get wrong.

**Learners** find out which value was chosen so the system can act on the decision. In the simplest scheme, each acceptor notifies all learners whenever it accepts a value; a learner concludes a value is chosen once it hears the same (proposal number, value) from a majority of acceptors. To reduce the message explosion of every acceptor telling every learner, a common optimization uses a *distinguished learner* (or a small set) that acceptors report to, which then informs the others. Learners embody the "learned" side of the choosing/learning gap: the value became chosen the moment a majority accepted it, but a learner only *knows* this once it has gathered the majority of acceptance notifications.

The role separation is pedagogically vital but physically fluid. In a typical deployment, every server is *all three* — it proposes on behalf of clients it talks to, it acts as an acceptor storing votes, and it learns decisions to apply them to its state machine. This is why Paxos "clusters" are usually described as N symmetric nodes rather than separate pools of proposers and acceptors. But when reasoning about *correctness*, always separate the roles in your head: ask "what does the acceptor logic guarantee?" independently of "what does the proposer logic do?", because the safety proof depends on the acceptor rules holding regardless of proposer behavior.

A useful way to appreciate the acceptor's centrality is to notice that it is the only role with *durable state that safety depends on*. A proposer that crashes loses only its in-progress attempt; another proposer can pick up and drive a decision, because the *acceptors* hold the authoritative record of what has been promised and accepted. A learner that crashes loses only its knowledge, which it can re-derive by re-querying acceptors. But if an *acceptor* loses its durable state (or lies about it), the quorum-intersection argument collapses and two values can be chosen. This asymmetry — acceptors are the trusted memory, proposers and learners are replaceable drivers and observers — is why the acceptor code is where implementation care concentrates, and why "persist before reply" is drilled specifically into the acceptor's handlers.

There is also a nice intuition for *why three roles* rather than, say, one. Splitting "who wants a decision" (proposer) from "who remembers votes" (acceptor) from "who acts on the decision" (learner) lets each role be *simple and independently reasoned about*. The proposer can be aggressive and even buggy without threatening safety, because the acceptor rules are the backstop. The acceptor can be trivially dumb, because it never has to make policy — only enforce two guards. The learner can be entirely passive. This factoring — push all safety-critical simplicity into a passive component (the acceptor) and let the active components (proposers) be replaceable and untrusted — is a design pattern worth stealing for other distributed problems: concentrate the invariant in the dumbest, most-easily-verified place.

### 1.3 Proposal (ballot) numbers

**Proposal numbers** (equivalently ballot numbers) are the logical clock of Paxos, and getting them right is essential. They must satisfy two properties: they are **totally ordered** (any two are comparable), and each proposer draws from a **disjoint, ever-increasing** supply so that no two proposers ever use the *same* number. A standard construction: a proposal number is a pair `(round, proposerID)` compared lexicographically, or equivalently the integer `round * N + proposerID` for N proposers. This guarantees uniqueness (the proposerID breaks ties) and lets each proposer generate strictly increasing numbers (bump `round` each attempt).

Why must proposal numbers be unique per proposer? Because the safety argument relies on being able to *totally order* all proposals and to reason that "the highest-numbered proposal that could have been chosen" is well-defined. If two proposers could use the same number for different values, the ordering would be ambiguous and P2 could be violated. Uniqueness is cheap to arrange (just fold in the proposer's ID) and is a non-negotiable precondition. A common implementation bug is generating proposal numbers that can collide across proposers — for example, using a shared wall-clock timestamp with insufficient resolution — which silently breaks safety.

Why must they be ever-increasing *per proposer*, and durably so? Because an acceptor's promise is "I will not accept anything numbered below X." If a proposer, after a crash and restart, reused a number it had used before (or a lower one), acceptors would reject it — harmless to safety but bad for liveness — or worse, if the durable tracking is broken, it could interfere with the total order the proof relies on. Practical implementations persist the highest proposal number a proposer has used, or derive it from a durable monotonic source, so that even across restarts the numbers only ever climb. This is the proposer-side analog of the acceptor's durable state.

A subtle but important point: proposal numbers do **not** need to be gapless or densely packed, and there is no requirement that a proposer "win" with the first number it tries. It is entirely normal for many proposal numbers to be started and abandoned. The numbers are a *coordination device* for establishing precedence, not a scarce resource — burning through them via repeated retries is fine for correctness (though rampant retries indicate a liveness problem like dueling proposers, addressed in §8). Think of proposal numbers the way you think of Lamport timestamps: a monotonic ordering tool, not a count of anything meaningful.

A final note on ballot numbers that connects to the broader Phase 4 theme: the ballot number is an *epoch* in the file-01 sense — a monotonic leadership clock used to fence stale actors. When a new proposer picks a higher ballot, it is starting a new "epoch" of leadership, and the acceptors' promise ratchet fences out any proposer from an older epoch. This is precisely the same mechanism as Raft's term and Zab's epoch and, later, the fencing token of distributed locks. Recognizing the ballot number as "Paxos's name for the universal epoch/fencing mechanism" is one of the unifying insights of this phase — the same idea appears in every protocol, wearing different names, always doing the job of rendering stale actors harmless.

### 1.4 The two phases

Basic Paxos runs in **two phases**, each a round-trip between a proposer and a majority of acceptors.

**Phase 1 (Prepare / Promise) — establishing precedence and learning history.** The proposer picks a proposal number `n` higher than any it has used, and sends `Prepare(n)` to (at least) a majority of acceptors. Each acceptor that receives `Prepare(n)` checks: is `n` greater than the highest number I have already promised? If yes, it *promises* not to accept any proposal numbered below `n`, records `n` as its new `promisedNum`, and replies `Promise(n, acceptedNum, acceptedValue)` — critically including *any value it has already accepted* and the number under which it accepted. If `n` is not greater than its current promise, the acceptor ignores the request (or replies with a rejection carrying its higher promise, an optimization). Phase 1 accomplishes two things at once: it *reserves* the proposal number `n` (so lower-numbered proposals can no longer be chosen), and it *harvests the history* — telling the proposer about any value that might already be on its way to being chosen.

**Phase 2 (Accept / Accepted) — committing a value.** If the proposer received `Promise` replies from a majority, it now chooses the value to propose according to the crucial rule: *if any acceptor reported an already-accepted value, the proposer must use the value associated with the **highest** reported proposal number; only if no acceptor reported any accepted value is the proposer free to use its own desired value.* The proposer then sends `Accept(n, value)` to a majority of acceptors. Each acceptor that receives `Accept(n, value)` checks: have I promised to anything higher than `n`? If not, it *accepts* the proposal — recording `acceptedNum = n`, `acceptedValue = value` — and replies `Accepted(n)`. If it has since promised to a higher number (because another proposer ran Phase 1 in between), it rejects. If a majority accept, the value is *chosen*.

The interplay between the phases is where the magic lives, and it is worth stating the causal chain explicitly. Phase 1 forces the proposer to *discover* any value that could already be chosen (via quorum intersection: the proposer's Phase-1 majority must overlap any prior Phase-2 majority, so it *sees* any chosen value). The "adopt the highest accepted value" rule in Phase 2 then forces the proposer to *carry that value forward* rather than overwrite it. Together, these guarantee P2: a chosen value can never be replaced by a different one at a higher proposal number, because every higher-numbered proposal is compelled — by what it learns in Phase 1 — to propose the same value. This is the entire safety argument in miniature, and the rest of the file elaborates it.

### 1.5 Why the "adopt highest accepted value" rule is the linchpin

Let us dwell on the single most important rule in Paxos, because misunderstanding it is the #1 barrier to understanding the algorithm. In Phase 2, the proposer does *not* get to propose whatever it wants (unless the acceptors' history is empty). It must propose the value that was accepted at the *highest proposal number* among all the `Promise` replies it received. Why the *highest*, and why is this safe?

Consider what could have happened before this proposer arrived. Some earlier proposer might have gotten a value `v` chosen — accepted by a majority — at some proposal number `m < n`. If so, then *any* majority the current proposer contacts in Phase 1 *must include at least one acceptor from that earlier majority* (quorum intersection!). That acceptor will report `acceptedValue = v` at number `m` (or possibly a higher number, if yet another proposal intervened). So the current proposer *will see* `v` in its Phase-1 replies. By the rule, it adopts the value at the highest reported number — and the safety argument (developed rigorously in §5) shows that this highest-reported value is necessarily `v` (or a value that is itself already destined to be `v`). Thus the proposer is *forced* to re-propose `v`, and the chosen value propagates forward unchanged.

The reason it must be the *highest*-numbered accepted value, not just *any* accepted value, is that acceptors may report *stale* values from proposals that were started but never chosen. Imagine acceptor A accepted value `x` at number 3 (from a proposal that never reached a majority), and acceptor B accepted value `y` at number 5 (from a proposal that *did* reach a majority — got chosen). A proposer running Phase 1 and hearing both reports must adopt `y` (number 5), not `x` (number 3), because `y` is the one that might be chosen. Adopting the highest-numbered value is a conservative rule that guarantees the proposer never overwrites a value that could already be chosen, while still allowing it to propose freely when the history is genuinely empty.

This is also why Paxos is *safe even with multiple concurrent proposers*. No matter how many proposers run Phase 1 and Phase 2 in interleaved chaos, each one is bound by the same rule: adopt the highest accepted value you see. So they cannot contradict each other — the moment any value is chosen, every subsequent proposer is compelled to carry it forward. Concurrency can *stall* progress (dueling proposers, §8) but can *never* violate safety. This decoupling — concurrency threatens only liveness, never safety — is the hallmark of a correctly-designed consensus algorithm, and Paxos achieves it through this one linchpin rule.

To cement the intuition, consider what the rule is *really* saying at a human level: "before you assert your opinion, ask around; and if you discover the group has already committed to something, defer to that commitment rather than pushing your own." A proposer is a would-be leader who, upon taking charge, first *investigates what decisions are already in motion* and *honors them* before adding anything new. This is exactly what a responsible incoming manager does — learn what commitments the team already made before issuing new directives — and it is exactly what a new Multi-Paxos leader does when it repairs the log on takeover. The adopt-highest rule is Paxos formalizing the discipline of "don't overwrite commitments you didn't know about," and quorum intersection is what *guarantees* you'll always find out about them.

One more subtlety that catches careful readers: the rule adopts the highest *accepted* value, but a merely-accepted value need not be *chosen* (it might have been accepted by only one acceptor from a proposal that never reached a majority). Adopting it anyway is *conservative and safe* — you might carry forward a value that was not actually chosen yet, but you will never *contradict* one that was. If the adopted value turns out not to have been chosen, no harm done: the proposer simply gets it chosen now, which is a perfectly valid outcome. The rule errs on the side of caution, and that caution is free because Paxos only needs to avoid *contradicting* chosen values, not to precisely identify them. Understanding that "adopt-highest is conservative, and conservatism is safe and costless here" resolves a common source of confusion about why the rule adopts values that might not be chosen.

To test your grasp of the linchpin rule, consider a common point of confusion: "if the proposer must adopt an existing value, how does *any* new value ever get chosen?" The answer is that the adopt-highest rule only forces adoption when acceptors report an *existing accepted value*. When the history is genuinely empty (no acceptor has accepted anything for this slot), the proposer is free to use its own desired value — and that is how new values enter the system. So the rule is "adopt if something exists, otherwise you're free," which means the *first* proposer to reach a majority on an empty slot chooses freely, and everyone after is bound to that choice. New values get chosen precisely in the empty-history case; the rule only constrains proposers arriving *after* a value is already in flight. This resolves the apparent paradox and clarifies exactly when a proposer has freedom versus obligation.

### 1.6 What Paxos guarantees (and what it does not)

To be precise about the contract: basic Paxos guarantees **agreement** (only a single value is ever chosen; once chosen, no different value can be chosen) and **validity** (the chosen value was proposed by some proposer). It does *not* guarantee **termination** unconditionally — under adversarial timing (or persistent dueling proposers), it can fail to make progress forever, exactly as FLP demands. In practice, termination is achieved by electing a *distinguished proposer* (a leader) so that, most of the time, only one proposer is active and progress is smooth; this is the Multi-Paxos optimization (§1.7).

Paxos also does *not* by itself provide a *replicated log* or a *state machine* — basic Paxos decides one value. Turning it into a useful service requires running many instances (one per log slot) and layering a deterministic state machine on top, which is Multi-Paxos plus the replicated-state-machine pattern from file 01. And Paxos says nothing about *membership changes* (adding/removing acceptors) — that requires a reconfiguration protocol (§1.8), which is one of the trickier parts of any real Paxos deployment. Being clear about these boundaries prevents the common mistake of expecting "Paxos" to hand you a complete distributed database; it hands you the *agreement primitive* on which such a database can be built.

It is also worth clarifying what "validity" means concretely in Paxos, because it is weaker than beginners often assume. Paxos guarantees the chosen value was *proposed by some proposer* — nothing more. It does *not* guarantee the value is "correct" by any application criterion, does not guarantee it is the "first" or "majority-preferred" proposal, and does not prevent a leader from proposing a value no client asked for (e.g., a no-op to establish leadership). Application-level correctness (was this a valid command? is this the right value?) is entirely the application's responsibility, layered *above* Paxos. Paxos's job is narrow: ensure everyone agrees on *one* proposed value. Expecting it to enforce application semantics is a category error — it is a *consensus* primitive, not a *validation* primitive, and keeping that boundary clear prevents a class of design confusion.

A related boundary: Paxos provides *agreement*, not *ordering across independent decisions* by itself. Basic Paxos decides one value in isolation; it says nothing about how multiple decisions relate. The *ordering* of a replicated log comes from Multi-Paxos assigning decisions to numbered slots and applying them in slot order — a structure built *on top of* Paxos, not inherent to it. This is the same point as file 01's consensus-to-atomic-broadcast reduction: you get total order by running one consensus instance per slot and processing slots in order. Understanding that Paxos alone gives you agreement-on-one-value, and that *ordering* is an additional layer, clarifies exactly what the "Multi" in Multi-Paxos contributes and why a replicated state machine needs both.

### 1.7 Multi-Paxos and the stable leader

**Multi-Paxos** is basic Paxos applied to a *sequence* of decisions, one Paxos instance per log slot (index). Naively, each slot runs both phases independently, but this is wasteful: Phase 1 (prepare) is really about *establishing a proposer's right to propose*, and that right, once established, can span *many* slots. Multi-Paxos exploits this: a proposer runs Phase 1 *once* with a proposal number `n`, and if it succeeds (gets promises from a majority for *all future slots*), it becomes the **stable leader** and can then drive Phase 2 alone for slot after slot with a *single round-trip each* — no more prepare phase per decision. This collapses the steady-state cost from two round-trips to one, matching Raft's efficiency.

The stable-leader optimization is the practical heart of every real Paxos system, and it changes the character of the protocol dramatically. In steady state, Multi-Paxos looks almost identical to Raft: one leader accepts client commands, assigns them to consecutive log slots, and replicates each with one round of `Accept` (analogous to Raft's `AppendEntries`), committing once a majority acks. Phase 1 only re-runs when leadership changes — when the current leader is suspected dead and a new proposer wants to take over, it runs a prepare with a higher number to establish its precedence and, importantly, to *learn any partially-accepted values* in slots the old leader may have left incomplete (the same "adopt highest accepted" rule, now applied per slot to repair the log). Understanding that "Phase 1 = leader election + log repair, Phase 2 = normal replication" is the key to seeing Multi-Paxos as a coherent, efficient system rather than a pile of independent instances.

A subtle difference from Raft, worth flagging now to prepare for the next file, is that Multi-Paxos permits *gaps* in the log and *out-of-order commitment*. Because each slot is an independent Paxos instance, slot 7 can be chosen before slot 5 (if slot 5's accept is delayed). The leader must eventually fill any gaps (it cannot *apply* slot 7 to the state machine until slots 5 and 6 are also chosen and applied, since the state machine needs commands in order), but the *choosing* can happen out of order. Raft deliberately forbids this — its log must have no gaps and entries commit strictly in order — trading Multi-Paxos's flexibility for a simpler invariant. This gaps-and-ordering difference is one of the genuine (not merely cosmetic) distinctions between the two, and it stems from Raft's design goal of making the log easier to reason about. Neither is more correct; they are different points on the simplicity-versus-flexibility spectrum.

A helpful way to hold the Multi-Paxos mental model is the slogan "*one election, many decisions.*" Basic Paxos couples election (Phase 1) and decision (Phase 2) into every single agreement, paying for both each time. Multi-Paxos decouples them: elect a leader once (one Phase 1 across all slots), then make many decisions cheaply (one Phase 2 each). The election is expensive but rare; the decisions are cheap and frequent. This decoupling is the entire performance story, and it is exactly analogous to how you would run any organization — you do not re-elect the chairperson before every vote; you elect once and then decide many things under that chairmanship, re-electing only when the chair changes. Multi-Paxos formalizes this obvious efficiency, and Raft builds its whole design around making it central.

### 1.8 Membership changes (reconfiguration)

A production Paxos system must occasionally change its set of acceptors — replace a failed machine, grow from 3 to 5 nodes, shrink for cost. This is **reconfiguration**, and it is genuinely subtle because the safety argument depends on *quorum intersection*, which depends on *which set of acceptors constitutes a majority* — and that set is exactly what you are changing. If you naively swap the acceptor set, you can create a window where two disjoint "majorities" (one under the old config, one under the new) each choose a different value: split-brain via reconfiguration.

The standard Paxos approach to reconfiguration is elegant: *treat the configuration itself as a value decided by Paxos*. The current configuration is stored in the log (or a special slot), and to change it, you propose the new configuration as a Paxos decision. To avoid the overlap hazard, the classic technique limits how far ahead the leader may propose: with a concurrency window `α`, the configuration that governs slot `i` is the one decided at slot `i − α`, so configuration changes take effect only after a bounded delay, ensuring no two configurations are ever "active" for the same slot simultaneously. Raft solves the same problem differently, with *joint consensus* (an intermediate configuration requiring majorities of *both* old and new sets), which we cover in the Raft file; the two approaches solve the same fundamental hazard. The takeaway is that reconfiguration is not an afterthought — it is a first-class, safety-critical part of any real consensus deployment, and it is one of the places where naive implementations most often introduce bugs.

To make the reconfiguration hazard concrete: imagine a 3-node cluster {A, B, C} growing to 5 nodes {A, B, C, D, E}. If the change is not carefully sequenced, there is a window where a "majority of the old config" is any 2 of {A,B,C} and a "majority of the new config" is any 3 of {A,B,C,D,E}. These can be *disjoint*: {A, B} (old majority) and {C, D, E} (new majority) share no node — so two different values could be chosen, one under each config, with no overlapping acceptor to prevent it. Split-brain via reconfiguration. The α-window (or joint consensus) prevents this by ensuring the configuration in effect for any given slot is unambiguous and that transitions require overlap. The deeper lesson is that *the safety argument is relative to a fixed acceptor set*, so changing that set must itself be done through a consensus-protected, overlap-preserving procedure — you cannot change the rules of the game while the game relies on those very rules. This is among the most error-prone parts of consensus, and it is a strong argument for using a library that has already gotten it right.

---

## 2. Why does it matter?

### 2.1 It was the first proven-correct, practical consensus algorithm

Paxos matters historically because it was the first algorithm to solve consensus *correctly* under the realistic model — crash faults, asynchronous network — *and* efficiently enough to deploy. Before Paxos, distributed systems relied on ad-hoc coordination that broke under partitions and crashes in exactly the ways file 01 catalogs. Paxos gave the field a *foundation*: a primitive with a rigorous safety proof that engineers could build on with confidence. Nearly every strongly-consistent distributed system built since the early 2000s traces its lineage to Paxos, either directly (Chubby, Spanner, Megastore) or through descendants (Raft, Zab, Viewstamped Replication). Understanding Paxos is understanding the intellectual bedrock of the entire strongly-consistent-systems industry.

It is fair to note that Leslie Lamport had, in fact, essentially solved consensus before others fully appreciated the problem — and that Barbara Liskov and Brian Oki independently discovered an equivalent solution (Viewstamped Replication) around the same time. The near-simultaneous, independent discovery of equivalent protocols is a sign that Paxos captured something *necessary* rather than arbitrary: given the constraints (crash faults, asynchrony, the FLP boundary), the space of correct solutions is narrow, and different researchers converged on essentially the same structure. This convergence is itself evidence for the "backwards" reading of §1.1 — the mechanisms of Paxos are largely *forced* by the safety goal, so anyone reasoning carefully toward that goal arrives at a similar place. When you find multiple independent teams inventing the same algorithm, you are usually looking at a forced solution to a fundamental problem, and consensus is exactly such a problem.

The historical impact is hard to overstate. Before Paxos gave the field a *correct, reusable* consensus primitive, distributed systems either avoided strong consistency (accepting anomalies) or used fragile, ad-hoc coordination that failed in production. Paxos changed the default: it became possible to *assume* a correct consensus building block and design around it. The strongly-consistent databases, lock services, and configuration stores that followed — and that now run much of the internet — were only feasible because someone had established, with a rigorous proof, that consensus could be solved safely under realistic assumptions. In this sense Paxos did for distributed systems what a proven cryptographic primitive does for security: it turned a hazardous, expert-only art into a composable engineering practice.

### 2.2 It teaches the deep structure of consensus

Even for engineers who will only ever *use* a library, Paxos matters because it exposes the *deep structure* that all consensus algorithms share, stripped to its essentials. The two-phase pattern (establish precedence and learn history; then commit), the reliance on quorum intersection for safety, the "adopt the highest already-accepted value" rule, the separation of safety (unconditional) from liveness (needs a stable leader) — these are not Paxos quirks, they are *the* structure of consensus. Raft, Zab, and VR all implement the same ideas with different vocabulary and packaging. Learn Paxos deeply and you can read any of them; learn only a packaged algorithm and you may mistake its incidental design choices for fundamental necessities. Paxos is the Rosetta Stone of consensus.

### 2.3 It underlies the systems you already depend on

The concrete reason Paxos matters is that it runs the infrastructure of the modern internet. Google's **Chubby** lock service (which underlies GFS, Bigtable, and much of Google's stack) is Paxos. **Spanner**, Google's globally-distributed database, runs Paxos groups for replication. **Megastore** and **Microsoft's Azure Storage** use Paxos-family protocols. **Apache Cassandra**'s lightweight transactions use Paxos for linearizable compare-and-set. When you use Google Cloud, or any service built on these, your data's durability and consistency rest on Paxos's safety proof holding. That is a remarkable amount of the world's infrastructure resting on one algorithm's correctness — and it is why getting Paxos *right* mattered enough to justify decades of careful proof and implementation work.

A concrete measure of Paxos's real-world reach: at various points, the durability of Gmail, Google Drive, Google Cloud databases, and countless internal Google services has ultimately rested on Paxos-replicated logs. When you consider that a single subtle bug in the adopt-highest rule or the durable-state ordering could, in principle, corrupt any of these, the decades of proof, careful implementation, and testing that went into Paxos become not academic fastidiousness but essential engineering. The correctness of one algorithm underwrites the trustworthiness of a substantial fraction of the world's data. That is a striking amount of consequence resting on the P2 invariant holding, and it is why "just use a tested implementation" is not timidity but wisdom.

### 2.4 It clarifies the cost of consensus

Paxos matters pedagogically because its explicit two-phase structure makes the *cost* of consensus visible in a way packaged algorithms obscure. Basic Paxos needs *two* round-trips to a majority per decision (prepare, then accept), which is why the stable-leader optimization (Multi-Paxos) exists to amortize the first phase away. Seeing this explicitly teaches a general lesson: consensus is expensive (at least one majority round-trip even when optimized), and the art of practical consensus is *amortizing and pipelining* that cost — batching many client commands into one round, keeping a stable leader to skip prepare, and reading from the leader's lease to avoid a round-trip on reads. Paxos, by wearing its cost on its sleeve, is the best teacher of *where* consensus spends its time and *how* systems claw that time back.

### 2.5 It generalizes: the Paxos family

Paxos matters because it is not a single algorithm but a *family* whose variants illuminate the design space of consensus. **Cheap Paxos** reduces the number of active acceptors by using auxiliary nodes only during failures. **Fast Paxos** shaves a message delay by letting clients propose directly to acceptors (at the cost of needing larger quorums and handling collisions). **Generalized Paxos** allows commuting commands to be committed out of order, increasing concurrency. **Flexible Paxos** shows that only Phase-1 and Phase-2 quorums must intersect, unlocking quorum-size tradeoffs. **Egalitarian Paxos (EPaxos)** removes the single leader entirely for better load distribution and latency in geo-distributed settings. Each variant is a different point on the tradeoff surface (latency vs. throughput vs. quorum size vs. leader dependence), and studying them teaches that "consensus" has a rich design space rather than a single answer. Understanding basic Paxos deeply is the prerequisite for understanding *any* of these, because they all preserve its core safety argument while relaxing or optimizing some other dimension.

Studying the Paxos family also inoculates you against believing any single consensus algorithm is "the answer." The existence of Fast Paxos (fewer message delays, larger quorums), EPaxos (leaderless, dependency-ordered), Flexible Paxos (relaxed quorum intersection), and Generalized Paxos (out-of-order commutative commands) demonstrates that consensus is a *design space* with genuine tradeoffs, not a solved point. Each variant optimizes a different axis — latency, throughput, load balance, quorum flexibility — while preserving the core safety argument. This teaches an important professional humility: when someone claims their consensus protocol is strictly best, the right response is "best on which axis, and at what cost on the others?" There is no free lunch in consensus; there is only a Pareto frontier of tradeoffs, and the variants map it out.

### 2.6 It is the benchmark for correctness reasoning

Finally, Paxos matters as the *reference standard* for how to reason about distributed correctness. Its safety proof — the P2 invariant maintained by quorum intersection and the adopt-highest rule — is the model that all subsequent consensus proofs imitate. When Raft's authors proved Raft correct, they proved analogous invariants (Leader Completeness, State Machine Safety); when someone verifies a new protocol in TLA+, they check properties in the Paxos mold. Learning to follow Paxos's safety argument trains you in the *style* of reasoning — invariants preserved by local rules, made global by quorum overlap, propagated by induction over a logical clock — that applies to every consensus and replication protocol. It is, in this sense, not just an algorithm to learn but a *method of thinking* about distributed safety to internalize.

---

## 3. What happens without it?

### 3.1 You reinvent it, badly

The most common thing that "happens without" Paxos (or an equivalent) is that engineers, facing a coordination problem, reinvent consensus from scratch — and get it wrong. As file 01 detailed, the failure modes are silent and catastrophic: two leaders after a partition, a committed value lost after a crash, a configuration change that splits the cluster. The specific value of Paxos here is that it is a *known-correct target*: rather than inventing your own two-phase-ish protocol and hoping, you can implement Paxos (or use a library) and inherit its proof. Every home-grown "we'll just use timeouts and a shared database to elect a leader" scheme is, in effect, an attempt to reinvent Paxos that omits exactly the subtle parts (the prepare phase, the adopt-highest rule, durable acceptor state) that make it correct.

The reinvention trap is so common because Paxos's rules *look* like overhead to someone who has not seen the failures they prevent. "Why two phases when one seems enough? Why persist before replying? Why adopt someone else's value?" — each rule appears to be an inefficiency until you encounter the specific catastrophe it averts. The naive engineer, optimizing for the happy path they can see, strips out exactly the machinery that handles the failure paths they cannot yet imagine. This is why the single most valuable thing a Paxos education provides is not the ability to *implement* it, but the ability to *recognize* when a home-grown coordination scheme has quietly omitted one of Paxos's safety-critical rules — and thus to catch the bug in design review rather than in a production data-loss incident.

### 3.2 The specific bugs Paxos's rules prevent

It is illuminating to enumerate the concrete bugs that each Paxos rule prevents, because each corresponds to a real failure a naive protocol would exhibit. *Without the prepare phase*, a proposer would blindly overwrite a value another proposer already got chosen — direct agreement violation. *Without the adopt-highest-accepted rule*, a proposer that ran prepare but then ignored the reported history would overwrite a chosen value — same violation. *Without durable acceptor state*, an acceptor that crashed and restarted could accept a value it had promised not to, or forget a value it accepted, breaking the quorum-intersection argument. *Without unique proposal numbers*, two proposers could use the same number for different values, making the total order ambiguous and P2 unprovable. *Without majority quorums*, two disjoint "quorums" could each choose a different value. Each of these is a real bug that appears in naive consensus attempts, and each is precisely closed by a Paxos rule. This is why the rules feel over-engineered until you see the bug each one kills.

It is worth cataloguing these rule-by-rule breakages because they double as a *review checklist* for any consensus-adjacent design. When you evaluate a proposed coordination scheme — your own or a colleague's — run down the list: does it have a prepare-equivalent that reserves precedence and learns history? Does it adopt existing values rather than overwrite them? Does it persist critical state before acknowledging? Does it use unique, ordered proposal identifiers? Does it require a majority for decisions? A "no" to any of these is a red flag pointing at a specific, known failure mode. This checklist transforms the abstract "consensus is subtle" into concrete, actionable review questions, and it is one of the most practically valuable takeaways of understanding why each Paxos rule exists.

### 3.3 The dueling-proposers livelock (Paxos's own liveness gap)

Paxos does not escape FLP, so it too has a liveness failure mode, and understanding it is part of understanding the algorithm. The classic scenario is **dueling proposers**: proposer P1 completes Phase 1 with number 1; before P1 finishes Phase 2, proposer P2 completes Phase 1 with number 2, causing acceptors to promise to 2 and reject P1's `Accept(1, ...)`; P1 retries Phase 1 with number 3, causing acceptors to reject P2's `Accept(2, ...)`; P2 retries with 4; and so on forever. Each proposer keeps invalidating the other's accept phase by starting a higher-numbered prepare, and neither ever completes both phases. No value is chosen — a pure liveness failure, exactly the kind FLP guarantees is possible. This is *not* a safety bug (no wrong value is chosen; nothing is chosen at all), but it is a real availability problem.

The reason the duel is worth studying in detail is that it teaches the *mechanism* by which FLP's abstract impossibility manifests in a concrete algorithm. FLP says "there exists an execution where no decision is ever made"; the dueling-proposers scenario is that execution, made explicit. The adversary (or an unlucky network) simply arranges for each proposer's prepare to arrive just after the other's, perpetually. Note that this requires *precise* timing — in a real network with jitter, one proposer usually gets far enough ahead to finish before the other interrupts, which is why duels are rare in practice even without mitigation. But "rare" is not "impossible," and a system that ignores the possibility can wedge under adversarial load. Seeing the duel as "FLP's non-terminating execution, instantiated in Paxos" connects the abstract theory of file 01 to the concrete behavior of a real algorithm.

The duel also illuminates *why* the mitigations work at the level of FLP's escape routes. A distinguished leader implements *partial synchrony* — it uses timeouts to ensure (usually) one proposer is active, restoring liveness after the network stabilizes. Randomized backoff implements *randomization* — it breaks the symmetry the adversary exploits, so two contending proposers are unlikely to stay in lockstep. Both are precisely the file-01 escapes applied to Paxos's specific liveness gap. This is a beautiful demonstration that the general theory (FLP + escape routes) predicts and explains the specific behavior (dueling proposers + leader/backoff), which is exactly what a good theory should do. If you understood file 01's escape routes abstractly, the duel and its fixes should feel like a worked example confirming that understanding.

The livelock is why real Paxos deployments always elect a *distinguished proposer* (leader): if only one proposer is active, there is no one to duel with, and progress is smooth. The leader is chosen by a weak, best-effort mechanism (any leader-election heuristic works, because *safety does not depend on there being exactly one leader* — two leaders just risk a duel, not a wrong answer). This is a beautiful illustration of the file-01 principle that failure detectors and leader election are needed only for *liveness*, never for *safety*: Paxos remains safe with zero, one, or many leaders; it is *live* only when there is effectively one. Randomized backoff before retrying Phase 1 is the other common mitigation, directly analogous to Raft's randomized election timeouts.

There is a poignant historical irony in the dueling-proposers scenario: it is often cited as evidence that "Paxos is broken" or "Paxos doesn't terminate," when in fact it is *evidence that Paxos correctly obeys FLP*. An algorithm that *never* livelocked under any conditions would be violating the FLP impossibility (which forbids guaranteed termination under asynchrony), so it could not be safe. The duel is not a defect to be embarrassed about; it is the visible price of a correct algorithm honestly respecting a fundamental limit. Systems that *claim* to never stall are either assuming synchrony (and will stall when that assumption breaks, just less visibly) or are unsafe. Understanding this reframes the duel from "Paxos's weakness" to "Paxos's honesty about the limits of the possible."

### 3.4 The absence of a reusable primitive

Finally, without Paxos (or Raft), there is no *reusable, composable* consensus primitive, and every coordination problem must be solved bespoke. The great contribution of Paxos was to *factor out* consensus into a single well-understood building block that can be invoked wherever agreement is needed — leader election, configuration, log replication, distributed locking — rather than re-solved each time. Coordination services like Chubby and ZooKeeper take this further, packaging Paxos-family consensus behind a friendly API so applications get the primitive without implementing it. Without this factoring, the industry would be a patchwork of one-off, individually-buggy coordination schemes. Paxos's deepest contribution may be conceptual: the very idea that consensus is *one problem*, solvable *once*, and reusable *everywhere*.

### 3.5 What breaks if you get the phases wrong

To sharpen the "what happens without it" theme, consider the specific breakage from omitting or reordering the phases — a common temptation for those who find two round-trips wasteful. Omitting Phase 1 entirely (jumping straight to Accept) gives you a protocol that can choose two different values whenever two proposers act concurrently, because neither learns of the other's value — an immediate agreement violation. Running Phase 2 *before* Phase 1 makes no sense (you have not reserved a number or learned history). Merging the phases (a single round-trip that both reserves and accepts) is essentially Fast Paxos, which *is* possible but requires *larger* quorums and explicit collision handling precisely to recover the safety the merge would otherwise lose. So the two-phase structure is not gratuitous: each phase does irreplaceable work, and shortcuts either break safety outright or must pay for the shortcut elsewhere (bigger quorums, collision recovery). This is a concrete instance of the general truth that consensus's costs are *fundamental*, not incidental — you can move the cost around, but you cannot make it vanish.

### 3.6 The illusion of a "simpler" consensus

A final cautionary note: the space of *incorrect* consensus algorithms that *look* simpler than Paxos is enormous, and every one of them is a trap. "Just have a coordinator pick a value and tell everyone" ignores coordinator failure. "Just take a majority vote of proposals" ignores that votes arrive asynchronously and proposers may crash mid-vote. "Just use timestamps and last-writer-wins" ignores that clocks are unsynchronized and provides no agreement at all. Each of these is simpler than Paxos and each is *wrong* — they violate agreement under some interleaving that Paxos's seemingly-baroque machinery specifically prevents. The existence of Paxos is evidence that the *simplest correct* solution to asynchronous crash-tolerant consensus is already about as complex as Paxos; you cannot get correctness for less. Internalizing this saves you from the recurring temptation to "simplify" consensus into incorrectness — a temptation that has produced a long history of production data-loss incidents.

---

## 4. Side-by-side comparison

The tables below contrast Paxos's roles, phases, and variants, and compare Paxos with its main alternative, Raft. Read them as decision aids: they clarify which variant fits which need and where Paxos and Raft genuinely differ versus merely differ in vocabulary.

A caution about the Paxos-vs-Raft comparison in particular: much of what looks like a "difference" between the two is actually a difference in *how the same idea is packaged*, not a difference in capability or guarantee. Both provide identical safety and liveness properties; both use a majority-quorum, leader-amortized structure; both fence stale leaders with a monotonic clock. The genuine differences are about *constraints Raft imposes to aid understanding* (no log gaps, in-order commit, mandatory strong leader) versus *freedoms Paxos permits* (gaps, out-of-order commit, optional leadership). When you read the comparison table, mentally tag each row as "genuine capability difference" or "packaging/philosophy difference" — most are the latter, and confusing the two leads to overrating the practical distance between the algorithms.

### 4.1 The three roles

| Role | Responsibility | Durable state | Initiates? |
|---|---|---|---|
| **Proposer** | Drives the two phases; advocates a value | Highest proposal number used | Yes |
| **Acceptor** | Votes; the fault-tolerant memory | promisedNum, acceptedNum, acceptedValue | No (responds only) |
| **Learner** | Discovers the chosen value | (optional) tally of acceptances | No |

The single most important row is the acceptor's durable state — those three fields *are* the memory that makes Paxos safe, and persisting them correctly (before replying) is the crux of a correct implementation. The "Initiates?" column captures a deep structural point: only proposers initiate, while acceptors and learners are purely reactive. This asymmetry — active drivers versus passive responders — is what lets the passive components be simple and trustworthy while the active ones carry the complexity. A well-designed distributed system often has exactly this shape: concentrate initiative (and thus the potential for bugs) in a few replaceable components, and make the safety-critical state live in dumb, reactive ones. Paxos is a masterclass in this factoring, and the roles table makes it visible at a glance.

A helpful exercise with the roles table is to trace a single physical server through it: your server *is* a proposer when a client asks it to get a value chosen, *is* an acceptor when a peer's prepare or accept arrives, and *is* a learner when it needs to apply a decision to its state machine. All three behaviors coexist in one process, sharing the network and the disk. This is why real Paxos code has a single server type that dispatches incoming messages to acceptor handlers, drives proposer logic for client requests, and maintains learner state — and why the durable-storage discipline must be respected across all of these concurrently, guarded by appropriate synchronization.

### 4.2 The two phases

| | Phase 1 (Prepare/Promise) | Phase 2 (Accept/Accepted) |
|---|---|---|
| Proposer sends | `Prepare(n)` | `Accept(n, value)` |
| Acceptor checks | Is n > my highest promise? | Have I promised anything > n? |
| Acceptor replies | `Promise(n, acceptedNum, acceptedValue)` | `Accepted(n)` or reject |
| Purpose | Reserve n; learn history | Commit the value |
| Value determined by | (n/a) | Highest accepted value seen, else proposer's own |
| Success condition | Majority promise | Majority accept ⇒ **chosen** |

### 4.3 Basic Paxos vs. Multi-Paxos

| Aspect | Basic (single-decree) Paxos | Multi-Paxos |
|---|---|---|
| Decides | One value | A sequence (log) of values |
| Phase 1 per decision | Yes (every decision) | No — once per leadership term |
| Steady-state round-trips | 2 (prepare + accept) | 1 (accept only) |
| Leader | Not required | Stable leader (distinguished proposer) |
| Use case | Teaching; one-off agreement | Real systems (replicated logs) |

The jump from basic to Multi-Paxos — amortizing Phase 1 across many slots via a stable leader — is *the* optimization that makes Paxos practical, collapsing two round-trips to one in steady state. Note that this table's rows are not describing two different algorithms but two *modes of the same algorithm*: Multi-Paxos *is* basic Paxos with the Phase-1 amortization and a log structure layered on. Every safety property of Multi-Paxos comes directly from basic Paxos applied per slot; the "differences" are all about efficiency and log management, not about the core agreement mechanism. Keeping this in mind prevents the common error of treating Multi-Paxos as a separate protocol to learn — it is an optimization pattern applied to the protocol you already know.

A quick way to sanity-check whether you have grasped the basic-vs-Multi distinction: ask "how many disk syncs and network round-trips does a single decision cost?" Basic Paxos: two round-trips (prepare, accept), each requiring acceptors to persist before replying. Multi-Paxos steady state: one round-trip (accept only), one persist per acceptor. If someone quotes you a Paxos latency or throughput number, your first question should be "basic or Multi, and is the leader stable?" — because the answer changes the cost by roughly 2x (or more, under contention). This single question separates people who understand Paxos's practical cost from those repeating the "Paxos is slow" folklore that applies only to the unoptimized basic form.

### 4.4 Paxos vs. Raft

| Aspect | Paxos (Multi-Paxos) | Raft |
|---|---|---|
| Design goal | Minimality, generality | Understandability |
| Leadership | Optional (safety without it); leader for liveness | Mandatory; strong leader central to design |
| Leader's log | May have gaps; fills them independently | No gaps allowed; leader log is authoritative |
| Log flow | Entries can be committed out of order | Entries committed in order only |
| Leadership clock | Ballot / proposal number | Term |
| Log repair | "Adopt highest accepted" per slot | Leader forces its log onto followers |
| Specification | Terse, general, many variants | Prescriptive, single well-defined algorithm |
| Reputation | Powerful but hard to understand | Easier to understand and implement correctly |

Paxos and Raft provide the *same* guarantees; the differences are in *design philosophy*. Paxos is a minimal, general kernel that permits many implementations (and thus many ways to go wrong); Raft is a prescriptive, opinionated packaging that constrains choices to make correct implementation likelier. The "strong leader" of Raft is really Paxos's stable leader made *mandatory and central* rather than *optional and peripheral*.

The most consequential rows for practitioners are "Leadership" and "Log flow." Raft's decision to make leadership *mandatory* (safety, not just liveness, is expressed through the leader) and to forbid log gaps and out-of-order commit is what makes Raft easier to reason about: there is always exactly one authoritative log (the leader's), and it grows monotonically without holes. Paxos's freedoms here (optional leadership, gaps, out-of-order commit) are more general and can enable higher concurrency, but they multiply the states an implementer must reason about, which is precisely the understandability tax Raft's authors set out to eliminate. When choosing between them, the question is rarely "which is more powerful?" (they are equivalent) but "which is easier for my team to implement, operate, and reason about correctly?" — and for most teams, Raft's constraints are a feature, not a limitation.

The "Log flow" row — entries committed out of order in Paxos versus strictly in order in Raft — is the difference most likely to surprise someone moving from one to the other. In Multi-Paxos, because each slot is an independent instance, slot 7 can be decided while slot 5 is still pending; the leader fills gaps and the state machine waits for the prefix to complete before applying. In Raft, the leader never creates a gap and entries commit strictly in sequence. This is not a correctness difference (both are safe) but a *reasoning* difference: Raft's no-gap invariant means "if I have entry i, I have all entries before it," which dramatically simplifies mental models and code, at the cost of the concurrency Paxos's gaps permit. It is the single clearest example of Raft trading Paxos's generality for understandability.

### 4.5 Paxos vs. Two-Phase Commit (2PC)

| Aspect | Paxos | Two-Phase Commit (2PC) |
|---|---|---|
| Problem | Consensus (agree on one value) | Atomic commit (all-or-nothing) |
| Fault tolerance | Tolerates minority failure (2f+1) | Blocks if coordinator fails |
| Unanimity | Majority suffices | All participants must agree; any can veto |
| Progress under crash | Yes (with quorum) | Can block indefinitely |
| Relationship | The robust primitive | A fragile cousin; often *backed by* Paxos |

A frequent confusion is treating 2PC as "consensus for transactions." They are different problems (§file 01): 2PC requires *unanimity* and *blocks* on coordinator failure, whereas Paxos requires only a *majority* and *survives* minority failure. Robust systems often make 2PC fault-tolerant by *storing its decisions in Paxos* — using consensus to back the commit coordinator, marrying atomic commit's unanimity with Paxos's fault tolerance.

---

## 5. How it works — step by step

This section walks through Paxos mechanics with pseudocode and Go, building from the acceptor's state (the heart of safety) through the proposer's two phases, into the safety argument, and finally to Multi-Paxos. For each snippet, focus on the guards and durable-state writes — that is where Paxos safety is won.

This section is organized to build understanding *bottom-up*: we start with the acceptor (the safety kernel, §5.1–5.3), then the proposer that drives it (§5.4), then the safety argument that justifies the whole thing (§5.5–5.6), and finally the Multi-Paxos and learning machinery that make it a usable system (§5.7–5.10). This order mirrors the "backwards" reading advocated in §1.1 — start from what protects safety and work outward to what enables use. As you read each snippet, ask the two diagnostic questions: *what invariant does this preserve* (usually the monotonic ratchet or P2), and *what would break if this line were removed or reordered* (usually a durable-state write moved after a reply, breaking crash-recovery safety).

A recurring structural note across all the snippets: the code separates the *safety-critical* parts (durable-state writes, guard conditions, value selection) from the *liveness-and-performance* parts (retries, backoff, batching, leader optimization). This separation is deliberate and reflects the algorithm's deepest property — safety is enforced by a small, invariant-preserving core, while liveness is a layer of coordination around it. When reading real consensus code, maintaining this mental separation is invaluable: it tells you which lines you must never touch (the safety core) and which you may tune freely (the performance layer).

### 5.1 The acceptor's durable state

Everything safe about Paxos lives in the acceptor's three durable fields. Get these right — and persist them before replying — and safety follows.

```go
// Acceptor is the fault-tolerant memory of Paxos. Its three durable
// fields, persisted BEFORE any reply, are the entire basis of safety.
type Acceptor struct {
    mu            sync.Mutex
    promisedNum   BallotNumber // highest Prepare I have promised to
    acceptedNum   BallotNumber // number of the proposal I last accepted
    acceptedValue []byte       // value of the proposal I last accepted
    store         StableStore  // durable storage (survives crash-restart)
}

// BallotNumber is (round, proposerID) compared lexicographically, giving a
// total order with per-proposer uniqueness (proposerID breaks ties).
type BallotNumber struct {
    Round      uint64
    ProposerID uint64
}

func (b BallotNumber) GreaterThan(o BallotNumber) bool {
    if b.Round != o.Round {
        return b.Round > o.Round
    }
    return b.ProposerID > o.ProposerID
}
```

The `BallotNumber` construction deserves emphasis: by pairing a per-proposer-incremented `Round` with a unique `ProposerID`, we get numbers that are *totally ordered* (any two comparable) and *never collide across proposers* (the ID breaks ties). This is the concrete realization of §1.3's requirement. The `StableStore` is not decoration — it is what turns a forgetful, restartable machine into the perfect-memory acceptor the safety proof assumes.

Observe that the acceptor struct carries a `sync.Mutex`. This is not incidental: an acceptor in a real system handles concurrent RPCs (prepares and accepts from multiple proposers arriving simultaneously), and its three durable fields are shared mutable state. Without the mutex, two concurrent handlers could interleave their read-modify-write of `promisedNum` and violate the monotonic ratchet — a data race that is also a safety bug. This is a concrete instance of the AGENTS.md rule "every shared mutable variable needs synchronization," and it is why you would run this code under `-race`. Consensus code is concurrent code, and the safety of the distributed protocol rests on the safety of the *local* concurrency; a race in the acceptor undermines the whole distributed argument.

Note also that `acceptedValue` is a `[]byte` (opaque bytes) rather than a typed value. This reflects a deliberate design choice: Paxos agrees on *opaque values* and is agnostic to their meaning. The value might be a client command, a configuration, a leader identity — Paxos does not care and does not interpret it. This opacity is what makes Paxos a *reusable primitive*: the same acceptor code serves leader election, log replication, and config agreement because it treats the value as bytes to be agreed upon, not as anything with semantics. When building on Paxos, you serialize your meaningful value to bytes, get those bytes chosen, and deserialize on the learning side.

### 5.2 Phase 1: the acceptor's Prepare handler

The acceptor's `Prepare` handler is a few lines, but every line is load-bearing. It promises to a higher number and *reports its accepted history*. Both of these functions — promising and reporting — are essential, and it is worth naming them separately. *Promising* (advancing `promisedNum` and refusing lower accepts thereafter) is the *fencing* function: it reserves this ballot's precedence and shuts out lower ballots. *Reporting the accepted history* is the *learning* function: it tells the proposer what may already be chosen. A prepare handler that promised but did not report history would fence correctly but leave the proposer blind to existing values, breaking the adopt-highest rule. A handler that reported but did not promise would inform the proposer but not reserve precedence, allowing a lower ballot to sneak in. Both functions are needed, and Phase 1 exists precisely to do both in one round-trip.

```go
// HandlePrepare processes a Phase 1 request. It promises to n if n exceeds
// any prior promise, and CRUCIALLY reports any value it has already
// accepted so the proposer can adopt it (maintaining P2).
func (a *Acceptor) HandlePrepare(n BallotNumber) (PromiseReply, error) {
    a.mu.Lock()
    defer a.mu.Unlock()

    if !n.GreaterThan(a.promisedNum) {
        // n is not higher than a promise we already made: reject. We
        // include our promisedNum so the proposer can skip ahead (opt.).
        return PromiseReply{OK: false, Promised: a.promisedNum}, nil
    }
    a.promisedNum = n
    // Persist the new promise BEFORE replying — else a crash could let us
    // later accept something below n, breaking the promise and safety.
    if err := a.store.SavePromise(n); err != nil {
        return PromiseReply{}, fmt.Errorf("persist promise: %w", err)
    }
    // Report any already-accepted value; this is how history propagates.
    return PromiseReply{
        OK:            true,
        AcceptedNum:   a.acceptedNum,
        AcceptedValue: a.acceptedValue,
    }, nil
}
```

The two critical elements: the `SavePromise` *before* the return (a promise that does not survive a crash is worthless — an amnesiac acceptor could accept a lower number after restart), and the inclusion of `AcceptedNum`/`AcceptedValue` in the reply (this is the channel through which any chosen value travels back to a new proposer, enabling the adopt-highest rule). Remove either and safety breaks.

It is worth walking through *exactly* how a crash between reply and persist would break safety, because the abstract rule "persist before reply" becomes compelling only when you see the concrete failure. Suppose the acceptor replies `Promise((5,2))` to proposer Q but crashes before `SavePromise` completes. Q, hearing the promise, believes this acceptor has committed not to accept below ballot (5,2). But the acceptor restarts with `promised=(0,0)` — amnesia. Now an *old* proposer P with ballot (3,1), whose accepts this acceptor should reject, sends `Accept((3,1), "wrong")`, and the amnesiac acceptor happily accepts it. If P now assembles a majority including this acceptor, "wrong" gets chosen at ballot (3,1) — even though Q may have gotten a *different* value chosen at (5,2) relying on this acceptor's (lost) promise. Two values chosen: agreement violated. The `SavePromise`-before-reply ordering is the single line preventing this precise, catastrophic sequence.

Notice too the optional rejection reply carrying `Promised: a.promisedNum`. This is a liveness optimization, not a safety requirement: by telling a rejected proposer *which* higher ballot won, the acceptor lets that proposer skip directly to a ballot above it on its next attempt, rather than blindly incrementing and getting rejected repeatedly. Without this hint, a proposer facing a much-higher promise would waste many round-trips climbing to it. Small optimizations like this — hints that accelerate the common case without affecting correctness — pervade production Paxos implementations, and distinguishing "safety-required" from "liveness-helpful" parts of the protocol is a key skill when reading real code.

### 5.3 Phase 2: the acceptor's Accept handler

The `Accept` handler accepts a value only if the acceptor has not promised to a higher number in the meantime. This is the moment where a value can become *chosen* — if this acceptor's acceptance is the one that pushes the count to a majority. But note the acceptor itself has *no idea* whether its acceptance constitutes the deciding vote; it simply accepts (if allowed) and replies. The "chosen" status is a global property computed elsewhere (by a learner or proposer counting acceptances), never something the acceptor knows. This reinforces the choosing/learning gap: the acceptor is a dumb participant in a distributed fact it cannot observe. Its job is narrow and local — enforce the guard, persist, reply — and precisely that narrowness is what makes it easy to get right.

```go
// HandleAccept processes a Phase 2 request. It accepts (n, value) only if
// no higher-numbered Prepare has intervened since — otherwise a newer
// proposer has precedence and we must reject.
func (a *Acceptor) HandleAccept(n BallotNumber, value []byte) (AcceptReply, error) {
    a.mu.Lock()
    defer a.mu.Unlock()

    if n.GreaterThan(a.promisedNum) || n == a.promisedNum {
        a.promisedNum = n       // accepting also implies promising to n
        a.acceptedNum = n
        a.acceptedValue = value
        // Persist accepted state BEFORE replying: the acceptance must be
        // durable for the quorum-intersection argument to hold on restart.
        if err := a.store.SaveAccepted(n, value); err != nil {
            return AcceptReply{}, fmt.Errorf("persist accept: %w", err)
        }
        return AcceptReply{OK: true, N: n}, nil
    }
    // We promised to a higher number since; reject this stale Accept.
    return AcceptReply{OK: false, Promised: a.promisedNum}, nil
}
```

Notice the guard `n >= a.promisedNum`: an acceptor accepts `n` only if `n` is at least its current promise. If a higher-numbered prepare arrived between this proposer's Phase 1 and Phase 2 (a dueling proposer), the promise will have advanced past `n` and this accept is rejected — the safety mechanism that prevents an outdated proposer from committing. Again, `SaveAccepted` *before* reply is non-negotiable.

There is a subtle detail in why the guard is `n >= promisedNum` (accept if *at least*) rather than `n > promisedNum` (accept only if *strictly greater*). When a proposer runs Phase 1 with number `n`, acceptors set `promisedNum = n`. Then in Phase 2 the *same* proposer sends `Accept(n, ...)` with that same `n`. If the guard required strictly greater, the acceptor would reject its own promised proposer's accept — a self-inflicted deadlock. So the guard must allow `n == promisedNum` (accepting the proposal you promised to) while rejecting `n < promisedNum` (a stale proposer superseded since). This off-by-one in the comparison is exactly the kind of subtle detail that, gotten wrong, produces an algorithm that promises but can never accept — a total liveness failure that looks baffling until you spot the comparison operator. Such details are why implementing Paxos correctly is harder than it looks and why using a tested library is wise.

Note that accepting also *advances the promise* (`a.promisedNum = n`). Accepting a value at `n` implicitly means promising to `n` — you cannot have accepted `n` while still willing to accept something below it. Keeping `promisedNum` in sync with acceptance maintains the invariant that `promisedNum >= acceptedNum` always, which the safety argument relies on. Forgetting this update is another subtle bug: an acceptor that accepts `n` but leaves `promisedNum` lower could then accept a *different* value at a number between the old promise and `n`, corrupting the total order. The single line `a.promisedNum = n` inside the accept handler closes this gap.

### 5.4 The proposer's two-phase drive

The proposer ties the phases together, and it is here that the *adopt-highest-accepted-value* rule is enforced. Unlike the acceptor, the proposer *is* the "intelligent" role — it makes decisions (which ballot, which value, whether to retry) based on aggregate information (the collected promises). But crucially, its intelligence is *bounded by the acceptor rules*: no matter how the proposer behaves, the acceptors' guards and the adopt-highest constraint keep the system safe. This is why the proposer can be aggressive, buggy, or even multiply-instantiated without endangering safety — the acceptors are the backstop. When implementing, you can iterate freely on proposer strategy (backoff, batching, leader heuristics) knowing that as long as the acceptor logic is correct, you cannot violate agreement. That freedom-within-a-safe-backstop is a wonderful property to design around.

```go
// Propose drives basic Paxos to get a value chosen. It returns the value
// that was actually chosen, which MAY differ from `desired` if a value was
// already (partially) chosen — the essence of Paxos safety.
func (p *Proposer) Propose(ctx context.Context, desired []byte) ([]byte, error) {
    n := p.nextBallot() // strictly increasing, unique to this proposer

    // --- Phase 1: Prepare ---
    promises, ok := p.sendPrepareToMajority(ctx, n)
    if !ok {
        return nil, ErrNoQuorum // could not get a majority of promises
    }

    // --- Choose the value per the linchpin rule ---
    value := desired
    var highest BallotNumber
    for _, pr := range promises {
        if pr.AcceptedValue != nil && pr.AcceptedNum.GreaterThan(highest) {
            highest = pr.AcceptedNum
            value = pr.AcceptedValue // ADOPT the highest accepted value
        }
    }
    // If any acceptor reported an accepted value, `value` is now that
    // (highest-numbered) value, NOT our `desired` — this preserves P2.

    // --- Phase 2: Accept ---
    if ok := p.sendAcceptToMajority(ctx, n, value); !ok {
        return nil, ErrNoQuorum // a higher proposer intervened; retry
    }
    return value, nil // `value` is now CHOSEN (accepted by a majority)
}
```

This function is the whole of basic Paxos from the driving side, and the loop in the middle is the linchpin. It scans all `Promise` replies, finds the one with the highest `AcceptedNum`, and adopts *its* value. Only if *no* acceptor reported any accepted value does `value` remain the proposer's `desired`. The comment "MAY differ from `desired`" is the single most important behavioral note: a correct Paxos caller must accept that it might get back a *different* value than it proposed, because a value was already on its way to being chosen. Callers that assume they always get their own value back have misunderstood consensus.

The retry-on-rejection behavior implied by `ErrNoQuorum` deserves comment, because it is where liveness lives. If Phase 2 fails (a higher proposer intervened and acceptors reject the accept), the caller must *retry the whole thing with a higher ballot* — and this retry loop, if unbounded and unbackoff'd, is exactly what produces dueling-proposer livelock. Production proposers wrap this in randomized exponential backoff and, in Multi-Paxos, defer to a single stable leader so that retries are rare. The `Propose` function shown is the *safety-correct core*; making it *live* in the face of contention requires the leadership and backoff machinery layered around it, which is a recurring theme: the safety kernel is small and complete, but liveness demands an additional layer of coordination.

A structural observation about this code: it embodies the "backwards" reading from §1.1. Read top to bottom, it is Phase 1, then value selection, then Phase 2. But its *reason for existing* is the value-selection loop in the middle — the two phases exist precisely to *feed* that loop the information (accepted history) it needs to preserve P2. If you deleted the value-selection loop and just proposed `desired`, both phases would still "run" but the algorithm would be unsafe. The phases are scaffolding; the adopt-highest selection is the load-bearing wall.

### 5.5 The quorum-intersection safety argument in code

To make the safety argument concrete, here is the check that underlies P2 — why a proposer's Phase-1 majority is guaranteed to *see* any chosen value.

```go
// A value is CHOSEN when accepted by a majority. Any later proposer's
// Phase-1 majority must intersect that accepting majority (m + m > n), so
// it is GUARANTEED to hear about the chosen value and adopt it.
func demonstrateIntersection(n int, acceptingMajority, prepareMajority []NodeID) bool {
    // For real majorities of the same n-set, this ALWAYS returns true.
    seen := make(map[NodeID]bool, len(acceptingMajority))
    for _, id := range acceptingMajority {
        seen[id] = true
    }
    for _, id := range prepareMajority {
        if seen[id] {
            return true // the shared acceptor carries the chosen value forward
        }
    }
    return false // impossible for two majorities of one set
}
```

This is the mechanical core of Paxos safety: because any two majorities of the acceptor set overlap, the acceptor in the overlap *remembers* the chosen value and *reports it* in Phase 1, forcing the new proposer to adopt it. The function is trivial, but the *guarantee* it encodes — always true for majorities — is the entire reason a chosen value can never be lost or contradicted.

The full inductive proof of P2 is worth sketching here, because seeing it once removes all mystery. Claim: if value `v` is chosen at ballot `m`, then any proposal issued at ballot `n > m` that gets chosen also has value `v`. Proof by strong induction on `n`. Base intuition: the proposer at ballot `n` ran Phase 1 with a majority `Q`. Since `v` was chosen at `m`, some majority `M` accepted `v` at `m`; `Q ∩ M ≠ ∅` (quorum intersection), so at least one acceptor in `Q` accepted `v` at `m` — unless it later accepted something at a ballot between `m` and `n`. By the inductive hypothesis, any value accepted at a ballot in `(m, n)` is *also* `v` (those ballots are `< n` and `> m`, and any chosen among them carries `v`; the acceptor rules ensure accepted-but-not-chosen values in that range also trace back to `v` through the same argument). Therefore the *highest* accepted value the proposer sees in `Q` is `v`, and the adopt-highest rule forces it to propose `v`. Hence the value chosen at `n` is `v`. QED. The whole proof is just "quorum intersection guarantees you see it; adopt-highest forces you to keep it; induction propagates it forward" — the three pillars stated over and over.

The reason this proof is worth internalizing rather than memorizing is that it *is* the algorithm's justification, and understanding it tells you which parts of Paxos are safety-critical (and thus must never be "optimized away"). Every step invokes exactly one of: durable acceptor state, quorum intersection, or the adopt-highest rule. Any implementation change that weakens one of those three — a non-majority quorum, a proposer that ignores history, an acceptor that forgets — breaks a step of this proof and thus breaks safety. When you review a Paxos-based design, mentally re-run this proof against it; wherever a step no longer holds, you have found a bug.

One more observation about the safety argument before moving on: it is entirely *local plus overlap*. Each acceptor enforces only local rules (promise higher, accept if not out-promised, remember durably); no acceptor ever needs to know the global state or coordinate with other acceptors directly. The *global* safety property (P2) emerges from these local rules *because* quorums overlap. This decomposition — local rules made globally correct by quorum intersection — is the single most important design pattern in consensus, and Paxos is its clearest expression. When you understand that you can achieve a global invariant through purely local checks plus guaranteed overlap, you have understood not just Paxos but the deep trick that all majority-based distributed algorithms share.

### 5.6 Rejecting stale proposers (the promise mechanism)

A short trace-in-code of how the promise mechanism fences out a dueling or resurrected proposer.

```go
// Illustrates the promise "ratchet": once an acceptor promises to a higher
// number, all lower-numbered Accepts are rejected forever. This fences out
// slow/old proposers, protecting safety at the cost of possible liveness
// churn (dueling proposers) if promises keep leapfrogging.
func (a *Acceptor) wouldAccept(n BallotNumber) bool {
    a.mu.Lock()
    defer a.mu.Unlock()
    // Accept only if n is at least the highest promise we've made.
    return !a.promisedNum.GreaterThan(n)
}
```

The "ratchet" property — promises only ever increase, and any accept below the current promise is rejected — is what makes an old proposer harmless. If proposer P1 (ballot 3) was slow and a new proposer P2 (ballot 5) ran Phase 1, every acceptor now has `promisedNum = 5`, so P1's `Accept(3, ...)` is uniformly rejected. P1 is fenced out. This is the *same fencing idea* as epochs/terms in file 01 and fencing tokens in the locks file — a monotonic number that renders the stale actor's actions inert.

The fencing here is *automatic and distributed*, which is what makes it robust. No central authority declares P1 deposed; instead, the *acceptors themselves*, each independently enforcing the ratchet, collectively refuse P1's stale accepts. P1 does not even need to know it has been superseded for safety to hold — it can keep trying forever with ballot 3 and simply keep getting rejected. This is a profound design property: safety does not depend on the stale actor *cooperating* or *noticing* its own demotion. Contrast this with a naive lock scheme where a lock holder that fails to notice its lease expired can wreak havoc; Paxos's ratchet, and its descendant the fencing token, make the *victim* (the acceptor/resource) the enforcer, so the stale actor's ignorance is harmless. This is exactly the principle the distributed-locks file builds on, and seeing it first in Paxos's promise ratchet is the ideal introduction.

Before the Multi-Paxos code, pause on what §5.1–5.6 have established: a *complete, correct, single-decree* consensus algorithm. Everything from here on is optimization and productization — turning "agree on one value" into "efficiently agree on a stream of values and apply them as a service." It is worth marking this boundary explicitly, because it clarifies what is *essential* (the acceptor rules, quorums, adopt-highest — all safety) versus what is *added for practicality* (stable leader, log slots, learning optimization — all liveness and efficiency). If you understand §5.1–5.6, you understand consensus; §5.7 onward is engineering to make it usable and fast, none of which changes the safety story.

### 5.7 Multi-Paxos: stable leader skips Phase 1

Here is the essence of the Multi-Paxos optimization — a leader that ran Phase 1 once for all slots drives Phase 2 alone thereafter.

```go
// Once a proposer has completed Phase 1 for ballot n covering ALL future
// slots (becoming the stable leader), it may drive Phase 2 for each new
// slot with a SINGLE round-trip — no per-slot prepare needed. This is the
// steady-state fast path that makes Multi-Paxos as cheap as Raft.
func (l *Leader) AppendCommand(ctx context.Context, cmd []byte) (slot uint64, err error) {
    slot = l.nextSlot()
    l.nextSlot()++
    // Skip Phase 1 (already done for ballot l.ballot across all slots).
    // Directly run Phase 2 for this slot's value.
    if ok := l.sendAcceptToMajority(ctx, l.ballot, slot, cmd); !ok {
        return 0, ErrLostLeadership // a higher ballot intervened; step down
    }
    l.commitIndex = slot // chosen: a majority accepted it
    return slot, nil
}
```

The steady-state cost is now *one* round-trip (the accept), matching Raft's `AppendEntries`. The prepare phase only re-runs on leadership change, where it doubles as *log repair* — the new leader's Phase 1 across all slots harvests any partially-accepted values the old leader left behind, and the adopt-highest rule per slot forces the new leader to complete them consistently. This is why "Phase 1 = election + repair, Phase 2 = normal operation" is the right mental model for Multi-Paxos.

The `ErrLostLeadership` return is the crucial detail that keeps a Multi-Paxos leader honest. Because the leader skips Phase 1 in steady state, it is *assuming* it still holds precedence for its ballot. But another node might have run a higher-ballot Phase 1 (starting to take over), in which case acceptors now reject this leader's accepts. When the leader sees its accepts rejected, it must recognize it has been superseded and *step down* — stop acting as leader — rather than blindly retrying, which would contribute to a duel. This "detect supersession and step down" logic is the Multi-Paxos analog of Raft's "a leader that sees a higher term reverts to follower," and it is essential: a leader that refuses to step down when out-balloted is a source of both livelock and confusion. The fast path's speed comes precisely from *not* checking precedence every time — so the leader must be ready to discover, via rejection, that its assumption has lapsed.

There is a subtle safety-versus-liveness point in the fast path worth making explicit. Skipping Phase 1 is a *liveness* optimization — it does not weaken safety, because the leader established precedence for its ballot across all slots during its one Phase 1, and the acceptors' ratchet still fences out any lower-ballot interloper. What the fast path *assumes* is that the leader's precedence has not been superseded; if that assumption is wrong, the accepts simply get rejected (safety preserved, leader steps down). So Multi-Paxos's optimization is safe by construction: it optimistically assumes stable leadership and *verifies* the assumption implicitly through the acceptor ratchet on every accept, falling back gracefully when the assumption fails. This pattern — optimistic fast path plus implicit verification plus graceful fallback — is a hallmark of well-designed high-performance consensus.

### 5.8 Learning the chosen value

A learner concludes a value is chosen once it has heard the same acceptance from a majority.

```go
// Learner concludes a value is chosen once a MAJORITY of acceptors report
// accepting the same (ballot, value). Because choosing is a distributed
// fact (a majority holds it), the learner discovers it after the fact.
type Learner struct {
    mu       sync.Mutex
    accepts  map[BallotNumber]map[NodeID][]byte // ballot -> acceptor -> value
    majority int
}

func (ln *Learner) OnAccepted(from NodeID, n BallotNumber, value []byte) (chosen []byte, ok bool) {
    ln.mu.Lock()
    defer ln.mu.Unlock()
    if ln.accepts[n] == nil {
        ln.accepts[n] = make(map[NodeID][]byte)
    }
    ln.accepts[n][from] = value
    if len(ln.accepts[n]) >= ln.majority {
        return value, true // a majority accepted (n, value): CHOSEN
    }
    return nil, false
}
```

This code makes the choosing/learning gap concrete: the value became *chosen* the instant a majority accepted it, but the learner only *knows* once it has collected those majority acceptances. In practice, to avoid every acceptor messaging every learner (O(acceptors × learners) messages), acceptors report to a *distinguished learner* (often the leader), which then broadcasts the decision — an optimization that trades a little latency for far fewer messages.

The choosing/learning gap has a practical consequence that surprises people: after a leader crash, the new leader may need to *re-discover* values that were chosen but never learned. As the §7b trace shows, a value can be chosen (a majority accepted it) and then the proposer crashes before telling anyone. The new leader's Phase 1 across all slots is exactly the mechanism for re-discovering these orphaned-but-chosen values — it queries acceptors, sees the accepted value in the overlap, and (via adopt-highest) completes and re-announces it. This is why a new leader cannot simply "start fresh" — it must first *learn what the previous regime may have chosen*. The gap between chosen and learned is thus not a mere curiosity; it is the reason leader takeover requires a log-repair scan rather than a clean slate.

A note on the message-complexity optimization: the naive scheme where every acceptor tells every learner is O(A × L) messages per decision, which explodes in large clusters. The distinguished-learner optimization routes all acceptances to one node (typically the leader, which is already collecting accepts), which then fans out the single decision to everyone — reducing per-decision learner traffic to O(A + L). This is one of many places where the pure algorithm's "everyone tells everyone" simplicity is traded for a hub-and-spoke pattern in production. The tradeoff is a single point of relay (mitigated because the relay is the already-central leader) for dramatically fewer messages, and it is representative of the gap between textbook Paxos and deployed Multi-Paxos.

A design decision worth flagging in the learner code is *where* learning happens. In this snippet, a dedicated `Learner` accumulates acceptances. In many real systems, the *proposer* itself is the learner — it is already collecting `Accepted` replies to know its proposal succeeded, so it learns the decision "for free" as a byproduct of driving Phase 2. Separate learners are more relevant when there are read-only replicas that did not participate as proposers but still need to know the outcome. The flexibility to place learning where it is convenient — in the proposer, in dedicated learners, or in every node — is another sign of Paxos's role separation paying off: because "learning" is a distinct, passive concern, you can situate it wherever your architecture prefers without touching the safety-critical acceptor logic.

### 5.9 Generating unique, increasing ballot numbers

The proposer-side discipline for ballot numbers, persisted so they never regress across restarts.

```go
// nextBallot produces a strictly increasing, per-proposer-unique ballot.
// It persists the round so that even after a crash-restart, numbers only
// ever climb — never reusing or lowering a number (which would confuse the
// total order the safety proof relies on).
func (p *Proposer) nextBallot() BallotNumber {
    p.mu.Lock()
    defer p.mu.Unlock()
    p.round++
    _ = p.store.SaveRound(p.round) // durable: survive restart monotonically
    return BallotNumber{Round: p.round, ProposerID: p.id}
}
```

Persisting the round is the proposer-side analog of the acceptor's durable state. Without it, a restarted proposer might reuse a number, causing spurious rejections (a liveness annoyance) and, if the durable ordering is truly broken, potential ambiguity in the total order. The `ProposerID` guarantees that even if two proposers happen to reach the same round, their ballots differ — preserving the uniqueness the proof requires.

A common real-world alternative to persisting the round on every increment (which adds a disk write to the critical path) is to persist it *lazily in chunks*: reserve a block of, say, 1000 round numbers with one disk write, hand them out from memory, and persist again only when the block is exhausted. On restart, jump past the entire reserved block. This trades a tiny amount of "wasted" round numbers (harmless, since numbers need not be dense) for far fewer disk writes — the same batching trick used for allocating database IDs. It is a good example of how the correctness requirement ("numbers only ever climb across restarts") can be met with an implementation far cheaper than the naive "persist every increment," as long as you respect the invariant. Recognizing which invariant must hold (monotonicity across restarts) versus which implementation is incidental (persist-every-time) is exactly the kind of judgment that separates a correct-and-fast implementation from a correct-but-slow one.

The lazy-persistence optimization described above generalizes to a broader principle in consensus engineering: *minimize synchronous disk writes on the critical path, but never at the cost of the invariants they protect.* Disk writes are among the slowest operations, so every one on the hot path hurts latency. Skilled implementations batch them (write several log entries per fsync), reserve ranges (round numbers), and group-commit (one fsync serves many concurrent operations' durability). All of these reduce disk-write frequency while preserving the essential ordering guarantee (state durable before reply). Distinguishing the *invariant* (durability before reply) from a *particular implementation* (fsync on every operation) is what lets you optimize safely — a recurring skill this file exercises repeatedly.

### 5.10 Putting it together — the message flow

Finally, the orchestration: a proposer running both phases against a set of acceptors, with a majority check at each step.

```go
// runPaxos orchestrates one full basic-Paxos decision, showing the majority
// checks that gate each phase. Returns the chosen value.
func (p *Proposer) runPaxos(ctx context.Context, desired []byte, acceptors []*AcceptorClient) ([]byte, error) {
    n := p.nextBallot()
    // Phase 1: gather promises from a majority.
    var promises []PromiseReply
    for _, ac := range acceptors {
        if pr, err := ac.Prepare(ctx, n); err == nil && pr.OK {
            promises = append(promises, pr)
        }
        if len(promises) >= majority(len(acceptors)) {
            break
        }
    }
    if len(promises) < majority(len(acceptors)) {
        return nil, ErrNoQuorum
    }
    // Choose value: adopt highest accepted, else desired.
    value := chooseValue(promises, desired)
    // Phase 2: gather accepts from a majority.
    acks := 0
    for _, ac := range acceptors {
        if ar, err := ac.Accept(ctx, n, value); err == nil && ar.OK {
            acks++
        }
        if acks >= majority(len(acceptors)) {
            return value, nil // CHOSEN
        }
    }
    return nil, ErrNoQuorum
}
```

This orchestration shows the two majority gates that define Paxos: a majority of promises unlocks Phase 2, and a majority of accepts constitutes a decision. Everything between — the ballot generation, the value choice — serves to make these two majority collections *safe*. If you understand why each gate requires a *majority* (quorum intersection) and why the value is *chosen* per the highest-accepted rule, you understand Paxos.

A practical note on the `break`-early loops: the code stops collecting as soon as it has a majority, rather than waiting for all acceptors. This is important for both latency and fault tolerance — you must not block waiting for the slowest (or crashed) acceptors, only for *a majority* to respond. In a 5-node cluster, once 3 have promised, the 4th and 5th are irrelevant to this decision; waiting for them would tie your latency to the slowest node and your liveness to nodes that may be down. This "wait for a quorum, not for everyone" pattern is fundamental to why consensus tolerates failures: by design, a minority of slow-or-dead nodes cannot hold up progress. Implementations typically send to *all* acceptors (for redundancy against loss) but *proceed* upon the first majority of responses, with the extra responses either ignored or used opportunistically.

The error handling also illustrates a real-world subtlety: individual RPC errors (a single acceptor unreachable) are *tolerated* — the loop simply does not count that acceptor toward the majority and moves on. Only the *aggregate* failure to reach a majority is fatal (`ErrNoQuorum`). This is the correct posture for a fault-tolerant protocol: individual component failures are expected and absorbed, and only the loss of a *quorum's worth* of components is an actual failure. Contrast this with code that returns an error on the first failed RPC — such code would be fragile, failing whenever any single node hiccuped, defeating the entire purpose of replication. Distinguishing "an individual failure to tolerate" from "an aggregate failure that matters" is a core competency in distributed-systems programming.

---

## 6. Mental models / diagrams

The diagrams below turn Paxos's message flow and safety argument into pictures. The two message-sequence charts (happy path and dueling proposers) and the safety diagram are the ones to internalize; if you can redraw them and narrate why the "adopt highest" rule keeps things safe, you have the algorithm.

A meta-note on reading message-sequence charts: the vertical axis is *time* (top = earlier), each vertical line is a *process*, and each arrow is a *message* whose slant suggests its travel time. The power of these charts is that they make *interleavings* visible — you can see exactly which messages arrive before which, which is where all consensus subtlety lives. When debugging a real consensus incident, reconstructing the actual message-sequence chart from logs (using logical timestamps to order events) is often the single most illuminating step, because the bug is almost always a surprising interleaving that a chart makes obvious. Practicing on these idealized charts builds the skill for the messy real ones.

### 6.1 Basic Paxos happy path (message sequence)

The clean two-phase flow with a single proposer and three acceptors.

```
  Proposer P              A1        A2        A3     (acceptors)
     │                     │         │         │
     │── Prepare(n=5) ────▶│         │         │      PHASE 1
     │── Prepare(n=5) ─────────────▶ │         │
     │── Prepare(n=5) ───────────────────────▶ │
     │◀─ Promise(5, ∅) ────│         │         │   (no accepted value yet)
     │◀─ Promise(5, ∅) ──────────────│         │
     │   (majority 2/3 promised → proceed; history empty → use own value)
     │                     │         │         │
     │── Accept(5, "x") ──▶│         │         │      PHASE 2
     │── Accept(5, "x") ────────────▶│         │
     │◀─ Accepted(5) ──────│         │         │
     │◀─ Accepted(5) ───────────────│         │
     │   (majority 2/3 accepted → "x" is CHOSEN)
     ▼
  value "x" chosen; learners informed
```

Study the two majority gates: the proposer proceeds to Phase 2 only after a majority *promise*, and declares "x" chosen only after a majority *accept*. Because the history was empty (all promises reported ∅), the proposer was free to use its own value "x". This is the common case in steady state — and in Multi-Paxos, the whole Phase 1 is skipped, leaving just the Phase 2 exchange.

Notice that the proposer only needed to reach *two* of the three acceptors at each gate — A1 and A2 sufficed for the majority, and A3's responses (or lack thereof) did not block progress. This is the fault tolerance in action: A3 could have been crashed or partitioned throughout, and the decision would still complete. The diagram shows all three receiving messages for completeness, but the *decision* is made the moment the second acceptor responds at each phase. Internalize this: consensus progress is gated on *a majority responding*, never on *everyone responding*, which is exactly why a minority of failures is survivable.

A subtle thing to appreciate about the happy path is how *few* messages it involves relative to what it accomplishes. Two round-trips (prepare/promise, then accept/accepted) to a majority is enough to establish an irrevocable, cluster-wide, crash-tolerant agreement. There is no chatter, no gossip, no multi-round negotiation — just two crisp exchanges. This economy is part of Paxos's elegance: it extracts the maximum guarantee (irrevocable consensus surviving minority failure) from the minimum coordination (two majority round-trips). And Multi-Paxos halves even that in steady state. When you internalize how little communication consensus fundamentally requires, you stop over-estimating its cost and start using it where it belongs.

### 6.2 Adopt-highest-accepted (the safety-preserving case)

What happens when a proposer arrives *after* a value has been (partially) chosen — the linchpin rule in action.

```
  Timeline: value "x" was earlier accepted by A1 and A2 at ballot 5.

  Proposer Q (new, ballot n=8)     A1(acc x@5)  A2(acc x@5)  A3(∅)
     │                                  │           │          │
     │── Prepare(8) ───────────────────▶│           │          │
     │── Prepare(8) ────────────────────────────────▶          │
     │── Prepare(8) ───────────────────────────────────────────▶│
     │◀─ Promise(8, acc="x"@5) ─────────│           │          │
     │◀─ Promise(8, ∅) ───────────────────────────────────────│  (A3)
     │   majority = {A1, A3}; A1 reports x@5 → HIGHEST accepted
     │   Q MUST adopt "x" (cannot use its own desired value!)
     │                                  │           │          │
     │── Accept(8, "x") ────────────────▶│           │          │
     │── Accept(8, "x") ───────────────────────────────────────▶│
     │◀─ Accepted(8) ×2 → "x" re-affirmed at ballot 8 (still "x")
     ▼
  "x" remains the chosen value — P2 preserved across the new ballot.
```

This is the picture that *is* Paxos safety. Even though Q wanted to propose its own value, its Phase-1 majority {A1, A3} included A1, which reported the already-accepted "x" at ballot 5. The adopt-highest rule *forces* Q to propose "x" at ballot 8. The chosen value survives the new ballot unchanged — exactly what P2 demands. No matter how many new proposers arrive, each is compelled to carry "x" forward.

The critical thing to verify in this diagram is *why Q could not have avoided seeing "x"*. Q's Phase-1 majority is any 2 of the 3 acceptors. The possible majorities are {A1,A2}, {A1,A3}, {A2,A3}. Since "x" was accepted by A1 *and* A2, *every* one of these majorities contains at least one acceptor that holds "x" — {A1,A2} contains both, {A1,A3} contains A1, {A2,A3} contains A2. There is no majority Q could assemble that misses "x" entirely. This is quorum intersection doing its job: because "x" was accepted by a *majority*, and Q must contact a *majority*, the two majorities *must* overlap on at least one "x"-holder. Q is trapped into learning "x" no matter which acceptors it happens to reach. Trace through the three possible majorities yourself; the impossibility of avoiding "x" is the tactile experience of understanding Paxos safety.

If you take one diagram from this file into your long-term memory, make it this adopt-highest picture. It answers the question that stumps almost everyone learning Paxos — "how does it prevent two values from being chosen?" — in a single glance: a new proposer *cannot avoid* seeing an already-chosen value, because every majority it could assemble overlaps the majority that chose the value, and the adopt-highest rule then forces it to carry that value forward. Prepare/promise, accept/accepted, ballot numbers — all the machinery exists to make this one picture true. Master this diagram and you can reconstruct the rest of Paxos from it.

### 6.3 Dueling proposers (the liveness failure)

How two proposers can livelock, each invalidating the other's Phase 2.

```
  P1 (ballots 1,3,5,...)          A1 A2 A3          P2 (ballots 2,4,6,...)
     │── Prepare(1) ─────────────▶ ok ok ok         │
     │   (promised 1)              │  │  │           │
     │                             │  │  │◀── Prepare(2) ──────│
     │                          promised 2 everywhere │
     │── Accept(1,"a") ──────────▶ REJECT (promised 2)│
     │   retry higher...          │  │  │           │
     │── Prepare(3) ─────────────▶ promised 3        │
     │                             │  │  │◀── Accept(2,"b") REJECT (promised 3)
     │                             │  │  │◀── Prepare(4) → promised 4
     │── Accept(3,"a") ──────────▶ REJECT (promised 4)│
     │        ... forever: neither completes both phases ...
     ▼                                                ▼
  NO value ever chosen — pure LIVENESS failure (safety intact).
```

The duel is the concrete form of Paxos's FLP-mandated liveness gap. Note that *safety is never violated* — no wrong value is chosen; simply *nothing* is chosen. The fix is a distinguished proposer (leader) so only one proposer is active, plus randomized backoff before retrying Phase 1 so that even if two briefly contend, one soon wins. This is exactly analogous to Raft's randomized election timeouts.

It is instructive to notice *why* the duel is self-perpetuating rather than self-resolving. Each proposer, upon being rejected, does the *locally rational* thing: bump its ballot and retry, so as to get above the promise that rejected it. But if both proposers do this in lockstep, they simply leapfrog each other forever — each new higher ballot invalidates the other's in-flight accept. The situation is a distributed version of two overly-polite people repeatedly stepping aside for each other in a doorway, each reaction perfectly reasonable yet the pair never making progress. The cure is *symmetry-breaking*: randomized backoff makes it unlikely both retry at the same instant, so one gets far enough ahead to complete both phases before the other wakes up. Designating a single leader is a stronger form of the same cure — remove one dancer from the doorway entirely. Both cures target liveness; neither is needed for (nor affects) safety.

This diagram also clarifies a frequently-misunderstood point: the duel is *not* a bug in Paxos to be fixed by a cleverer core algorithm. It is FLP made manifest — the theoretically-mandated price of solving consensus deterministically under asynchrony. No deterministic tweak to the two-phase protocol can eliminate the possibility of a duel; you can only make it *rare* (via leadership and randomization). Understanding that the duel is *inherent* rather than *incidental* is what stops engineers from searching for a "duel-free Paxos variant" that FLP proves cannot exist, and directs them instead to the correct mitigations.

A practical debugging tip that flows from the dueling-proposers diagram: if a Paxos-based system is *not making progress* but is *not corrupting data*, the first hypothesis should be a duel (or its Multi-Paxos cousin, repeated leadership contention). The signature is proposals repeatedly reaching Phase 2 and being rejected, with ballot numbers climbing steadily. The fix is almost always on the liveness side — introduce or stabilize leadership, add randomized backoff, widen election timeouts — never on the safety side. Recognizing "this is a liveness stall, not a safety bug" from the symptom (climbing ballots, no decision, no corruption) is exactly the categorical distinction file 01 stressed, and it directs your debugging energy correctly instead of hunting for a nonexistent safety violation.

### 6.4 The state of an acceptor (state machine)

An acceptor's durable state and how requests transition it.

```
        ┌─────────────────────────────────────────────┐
        │  Acceptor state: (promisedNum, acceptedNum,  │
        │                   acceptedValue)              │
        └─────────────────────────────────────────────┘
                 │
   Prepare(n):   │  if n > promisedNum:
                 ▼     promisedNum ← n   (persist!)   → Promise(n, acc*)
        ┌────────────────┐              else          → reject
        │  promised to n │
        └────────────────┘
                 │
   Accept(n,v):  │  if n ≥ promisedNum:
                 ▼     acceptedNum ← n; acceptedValue ← v (persist!)
        ┌────────────────────┐         else           → reject
        │ accepted (n, v)    │
        └────────────────────┘
     Monotonic ratchet: promisedNum only ever increases.
```

The acceptor is a tiny state machine whose only job is to enforce two guards (promise only to higher, accept only if not out-promised) and to remember durably. Its simplicity is deliberate — the less an acceptor does, the fewer ways safety can break. All the "intelligence" of Paxos is in the proposer; the acceptor is a dumb, reliable memory cell.

The monotonic-ratchet property annotated at the bottom of the diagram is worth stating as an invariant you can check: `promisedNum` never decreases, ever. Every transition either leaves it unchanged (a rejected request) or increases it (a promise or accept at a higher number). This monotonicity is what makes the total order of ballots meaningful at each acceptor and is the local property from which the global P2 invariant is built. If you ever find `promisedNum` decreasing in an implementation — perhaps due to a botched restart that reloads stale state, or a race in concurrent handlers — you have a safety bug, because it means the acceptor could re-accept something it had promised to reject. Guarding this monotonicity (and its durability across restarts) is the single most important correctness property to test in an acceptor.

The acceptor state machine diagram is deceptively simple, and that simplicity is the whole point. Compare it to the *proposer's* logic, which involves generating ballots, collecting quorums, selecting values, handling rejections, and retrying — a much richer behavior. The asymmetry is deliberate: all the complexity that can go wrong lives in the (replaceable, non-safety-critical) proposer, while the (safety-critical) acceptor is kept as dumb as possible. If you were to audit a Paxos implementation for safety bugs, you would spend most of your time on these few acceptor transitions and their durability, because that is where safety lives. The proposer can be wrong in a hundred ways and only *liveness* suffers; the acceptor being wrong in even one way threatens *safety*. Concentrate your correctness scrutiny accordingly.

### 6.5 Multi-Paxos steady state (the fast path)

Once a stable leader exists, the flow collapses to one round-trip per command.

```
  Stable Leader L (ran Phase 1 once for ballot n, all slots)
     │
  client cmd ──▶ L assigns slot i
     │
     │── Accept(n, slot=i, cmd) ──▶ A1  A2  A3   (Phase 2 only!)
     │◀─ Accepted ×majority ──────  ✓
     │   slot i CHOSEN → apply to state machine
     │
  next cmd ──▶ slot i+1 → Accept(n, i+1, cmd2) → ... (one RTT each)

  Phase 1 re-runs ONLY on leader change (doubles as log repair).
```

This is why Multi-Paxos is practical: in steady state it is one round-trip per decision, identical in cost to Raft. The expensive Phase 1 is amortized across the leader's entire tenure and only reappears on failover, where it also repairs any half-finished slots. Seeing this collapse is seeing why "Paxos is slow" is a myth about *basic* Paxos that does not apply to the *Multi-Paxos* systems actually deployed.

### 6.6 Log repair on leader takeover (state transition)

The subtlest Multi-Paxos operation is what a new leader does before it can serve new commands: repair the log by completing partially-accepted slots.

```
  Old leader crashed. New leader N (higher ballot) takes over:

  Step 1: N runs Phase 1 for its ballot across ALL slots.
          Acceptors reply with their accepted values per slot:

          slot 5: A1=cmdX@old, A2=cmdX@old, A3=∅   → majority has cmdX
          slot 6: A1=cmdY@old, A2=∅,        A3=∅   → only ONE has cmdY
          slot 7: A1=∅,        A2=∅,        A3=∅   → nothing

  Step 2: N REPAIRS each slot via adopt-highest:
          slot 5: cmdX was on a majority → re-Accept cmdX (was chosen)
          slot 6: cmdY on only one → re-Accept cmdY (complete it safely)
          slot 7: empty → free to place a new command or a no-op

  Step 3: Only AFTER repair may N append genuinely new client commands.

  Invariant preserved: any value the old regime CHOSE (slot 5) survives;
  partial values (slot 6) are safely completed; gaps (slot 7) are filled.
```

This diagram shows why leader takeover is not "start fresh" but "learn and complete." The new leader must scan every slot, discover any accepted values (which might be chosen), and re-propose them under its own ballot via adopt-highest — exactly the per-slot application of the §6.2 rule. Slot 5 illustrates a *chosen* value being preserved; slot 6 a *partial* value being safely completed (it may or may not have been chosen, but completing it is safe either way, per the conservative adopt-highest logic); slot 7 an empty slot the leader is free to fill (often with a no-op to establish its leadership quickly). Only after this repair sweep can the new leader safely append new commands. Raft achieves the same effect differently — the new leader forces its own log onto followers — but the goal is identical: never lose a committed entry across a leadership change.

The performance cost of this repair sweep is why *leadership stability matters so much*. Each takeover requires a Phase-1 round-trip covering all uncommitted slots plus repair accepts — a burst of work that stalls new commands until it completes. A system that churns leaders pays this repair cost repeatedly, which is both slow and a source of unavailability windows. This is the flip side of the amortization argument: Multi-Paxos is cheap *in steady state* precisely because it pays a *lump sum* (log repair) at each leadership change. Keeping leadership stable amortizes both the Phase-1 cost and the repair cost across many decisions, which is the whole economic case for the design.

This is why Multi-Paxos deployments invest heavily in *avoiding unnecessary leadership changes*: generous election timeouts, leader heartbeats to suppress challengers, and "leader stickiness" heuristics. A spurious election — triggered by a transient network blip that made followers wrongly suspect the leader — costs a full repair sweep for no benefit. The tuning of these timeouts is a classic liveness tradeoff (too tight and you get spurious elections; too loose and you tolerate a dead leader too long), and it is the same tradeoff Raft's randomized election timeouts navigate. Recognizing that "the expensive part of Multi-Paxos is leadership change, so minimize changes" is the key operational insight for running these systems well.

To make the amortization concrete: if a leader holds leadership for, say, an hour and processes a million decisions in that time, it ran Phase 1 *once* and Phase 2 a million times. The per-decision cost of Phase 1 is therefore one-millionth of a round-trip — effectively free. Only when leadership churns (frequent failovers) does the Phase-1 cost become significant, which is why *leadership stability* is a key performance metric (§9.5). A system that re-elects its leader every few seconds is paying Phase 1 constantly and performs terribly; a system with hour-long stable leadership pays it essentially never. This is why so much engineering effort goes into *keeping* a leader (heartbeats, appropriate timeouts, avoiding spurious elections) — the entire economic case for Multi-Paxos over basic Paxos rests on leadership being stable enough to amortize Phase 1 across many decisions.

A further optimization visible in this picture is *pipelining*. The leader need not wait for slot `i` to commit before proposing slot `i+1` — it can send `Accept(n, i+1, cmd2)` immediately, overlapping the round-trips. As long as it applies commits in slot order (and handles the case where a later slot commits before an earlier one, holding it until the gap fills), throughput becomes limited by bandwidth rather than latency. Combined with *batching* (packing many client commands into one slot's value, or one network message covering several slots), a well-tuned Multi-Paxos leader achieves throughput far higher than "one decision per round-trip" would suggest. These optimizations — pipelining and batching — are what make consensus-backed systems fast enough for real workloads, and they apply equally to Raft. The lesson is that the *latency* of a single decision (one round-trip) and the *throughput* of the system (many decisions in flight) are different quantities, and clever engineering decouples them.

---

## 7. Code snippet

The complete, runnable example below is a **deterministic single-node simulation of basic Paxos** with three acceptors, exercising both the happy path and the safety-preserving adopt-highest case. It follows the AGENTS.md preference for deterministic, race-free simulation so the behavior is reproducible.

The example is intentionally small enough to hold in your head and to run in seconds, yet it exercises the one property that *is* Paxos: that a second proposer, wanting a different value, is *forced* to re-choose the first proposer's already-chosen value. If you internalize nothing else from the code, internalize the second `propose` call and its output — it is the safety guarantee made executable. Everything a production system adds (networking, persistence, Multi-Paxos, reconfiguration) is scaffolding around this core behavior, which you can watch happen on your own machine.

```go
package main

import (
	"fmt"
	"sort"
)

// --- Ballot numbers: totally ordered, per-proposer unique ---
type Ballot struct{ Round, Proposer uint64 }

func (b Ballot) GT(o Ballot) bool {
	if b.Round != o.Round {
		return b.Round > o.Round
	}
	return b.Proposer > o.Proposer
}

// --- Acceptor: the durable memory of Paxos ---
type Acceptor struct {
	promised Ballot
	accNum   Ballot
	accVal   string
	hasAcc   bool
}

func (a *Acceptor) Prepare(n Ballot) (ok bool, accNum Ballot, accVal string, has bool) {
	if n.GT(a.promised) {
		a.promised = n
		return true, a.accNum, a.accVal, a.hasAcc
	}
	return false, Ballot{}, "", false
}

func (a *Acceptor) Accept(n Ballot, v string) bool {
	if !a.promised.GT(n) { // n >= promised
		a.promised = n
		a.accNum = n
		a.accVal = v
		a.hasAcc = true
		return true
	}
	return false
}

func majority(n int) int { return n/2 + 1 }

// propose runs basic Paxos against the given acceptors, enforcing the
// adopt-highest-accepted rule. Returns the CHOSEN value (may differ from
// `desired`).
func propose(accs []*Acceptor, n Ballot, desired string) (string, bool) {
	// Phase 1: Prepare → collect promises from a majority.
	type promise struct {
		accNum Ballot
		accVal string
		has    bool
	}
	var promises []promise
	for _, a := range accs {
		if ok, an, av, has := a.Prepare(n); ok {
			promises = append(promises, promise{an, av, has})
		}
	}
	if len(promises) < majority(len(accs)) {
		return "", false
	}
	// Choose value: adopt the highest-numbered accepted value, else desired.
	value := desired
	sort.Slice(promises, func(i, j int) bool { return promises[j].accNum.GT(promises[i].accNum) })
	for _, pr := range promises {
		if pr.has {
			value = pr.accVal // last (highest) wins after sort
		}
	}
	// Phase 2: Accept → collect accepts from a majority.
	acks := 0
	for _, a := range accs {
		if a.Accept(n, value) {
			acks++
		}
	}
	if acks < majority(len(accs)) {
		return "", false
	}
	return value, true // CHOSEN
}

func main() {
	accs := []*Acceptor{{}, {}, {}}

	// Round 1: proposer 1 proposes "x" — history empty, so "x" is chosen.
	v1, ok1 := propose(accs, Ballot{Round: 1, Proposer: 1}, "x")
	fmt.Printf("proposer 1 wanted \"x\": chosen=%q ok=%v\n", v1, ok1)

	// Round 2: proposer 2 proposes "y" at a HIGHER ballot — but "x" is
	// already accepted, so the adopt-highest rule FORCES it to re-propose "x".
	v2, ok2 := propose(accs, Ballot{Round: 2, Proposer: 2}, "y")
	fmt.Printf("proposer 2 wanted \"y\": chosen=%q ok=%v (safety!)\n", v2, ok2)

	if v1 == v2 {
		fmt.Println("AGREEMENT HELD: both rounds chose the same value.")
	} else {
		fmt.Println("BUG: agreement violated!")
	}
}
```

Running this prints that proposer 1's "x" is chosen, and then — crucially — that proposer 2, *despite wanting "y"*, is forced by the adopt-highest rule to re-propose and re-choose "x". The final line confirms agreement held. This is the entire safety story of Paxos in a single runnable program: no matter what a later proposer *wants*, once a value is chosen, every later proposer is compelled to carry it forward. Modify it to run the two proposals in interleaved phases and you can watch dueling-proposer livelock (Phase 2 rejections) without ever seeing a safety violation.

A few notes on the code's pedagogical simplifications, so you know what a *production* version would add. It is single-threaded and synchronous (no real network, no goroutines), so it cannot exhibit message loss, reordering, or true concurrency — real code would use RPCs, timeouts, and `context` cancellation, and would need the mutex-guarded acceptor of §5.1. It does not persist state, so it does not model crash-recovery — real code would `SaveAccepted`/`SavePromise` to disk before replying. And it decides a single value, not a log — real code would run this per slot with the Multi-Paxos leader optimization. But the *safety-critical logic* — the ballot ordering, the accept guard, and above all the adopt-highest value selection — is exactly what a correct implementation uses. Stripping away the network and persistence lets you see that core logic unobstructed, which is the point of the example.

The most instructive modification is to add a *second* proposer running *concurrently* with interleaved phases and a controllable message scheduler (as in file 01's simulation). You can then reproduce dueling-proposer livelock deterministically — watch each proposer's Phase 2 get rejected because the other's Phase 1 bumped the promise — and confirm that *no matter how you interleave*, the value chosen (if any) is always consistent. This hands-on experience of "livelock is possible but a wrong answer is not" is the single best way to internalize Paxos's safety/liveness split, far more convincing than any prose argument.

---

## 7b. Worked example (trace, step by step)

Hand-tracing a Paxos run with a crash and a competing proposer is the single most effective way to convince yourself the algorithm is safe. The trace below is worth working through with pen and paper, maintaining a table of each acceptor's durable state at every step. The payoff is seeing, concretely, how a value chosen by a crashed proposer — never announced to anyone — nonetheless survives and forces a competing proposer to adopt it. That is the whole safety argument, not as a proof but as a story you can follow step by step.

Let us hand-trace a full basic-Paxos run with a crash and a competing proposer, tracking every acceptor's durable state. Setup: three acceptors A1, A2, A3 (majority = 2). Proposer P1 has ID 1; proposer P2 has ID 2. Ballots are (round, proposerID). All acceptor state starts empty: `promised=(0,0)`, no accepted value.

**Step 1 — P1 Phase 1.** P1 picks ballot (1,1) and sends `Prepare(1,1)` to all three. Each acceptor sees (1,1) > (0,0), so each sets `promised=(1,1)`, persists it, and replies `Promise((1,1), no accepted value)`. P1 collects 3 promises (a majority). State now: A1,A2,A3 all `promised=(1,1)`, no accepted value.

**Step 2 — P1 chooses value.** P1 scans its promises: none report an accepted value, so the history is empty. P1 is free to use its own desired value, `"cmd-A"`.

**Step 3 — P1 Phase 2, partial.** P1 sends `Accept((1,1), "cmd-A")` to all three. Suppose A1 and A2 receive it: each checks (1,1) ≥ their `promised=(1,1)` — yes — so each sets `acceptedNum=(1,1)`, `acceptedValue="cmd-A"`, persists, and replies `Accepted`. The message to A3 is *delayed* (still in flight). P1 has 2 accepts = a majority, so **"cmd-A" is now CHOSEN** — even though A3 has not accepted it and no one has told the learners yet. State: A1,A2 `accepted=("cmd-A"@(1,1))`; A3 still empty; `promised=(1,1)` everywhere.

**Step 4 — P1 crashes.** Before informing learners or reaching A3, P1 crashes. The value "cmd-A" *is* chosen (a majority holds it), but this fact is not yet *known* to anyone — the classic choosing/learning gap. A learner watching would not yet conclude anything.

**Step 5 — P2 wants to propose something else.** P2, unaware of P1's outcome, wants to propose `"cmd-B"`. It picks ballot (2,2) and sends `Prepare(2,2)` to all three. Each acceptor sees (2,2) > (1,1), sets `promised=(2,2)`, persists, and replies. Critically, A1 and A2 include their accepted value: `Promise((2,2), accepted="cmd-A"@(1,1))`; A3 replies `Promise((2,2), no accepted value)`.

**Step 6 — P2 is FORCED to adopt "cmd-A".** P2 collects a majority of promises — say from A1 and A3. A1 reports an accepted value "cmd-A" at (1,1); A3 reports nothing. The highest-numbered accepted value among the promises is "cmd-A" at (1,1). By the adopt-highest rule, **P2 must propose "cmd-A", not its desired "cmd-B".** This is the moment safety is enforced: even though P1 crashed and never told anyone, its chosen value survived in A1's durable state and was surfaced to P2 via quorum intersection.

**Step 7 — P2 Phase 2.** P2 sends `Accept((2,2), "cmd-A")` to all three. All accept (each has `promised=(2,2)`, and (2,2) ≥ (2,2)), updating `acceptedValue="cmd-A"` at (2,2). P2 gets a majority of accepts. "cmd-A" is re-affirmed at the new ballot.

**Step 8 — Learning.** P2 (or a learner) now has a majority reporting "cmd-A"; the value is *known* chosen. Every node that applies the decision applies "cmd-A". **Agreement held** across a crash and a competing proposer: the value P1 got chosen is the value the whole system ends up with, and P2's "cmd-B" never had a chance once "cmd-A" was chosen.

```
Trace summary (durable acceptor state in brackets):

  t1  P1 Prepare(1,1) → all promise      [prom=(1,1)] ×3
  t2  P1 sees empty history → value="cmd-A"
  t3  P1 Accept(1,1,"cmd-A") → A1,A2 accept [acc=cmd-A@(1,1)]; A3 delayed
      → majority 2/3 → "cmd-A" CHOSEN (but not yet learned)
  t4  P1 ✗ crashes (no one has learned yet)
  t5  P2 Prepare(2,2) → all promise [prom=(2,2)]; A1,A2 report cmd-A@(1,1)
  t6  P2 majority {A1,A3}; A1 reports cmd-A → P2 ADOPTS "cmd-A" (not "cmd-B"!)
  t7  P2 Accept(2,2,"cmd-A") → all accept [acc=cmd-A@(2,2)]
  t8  majority → "cmd-A" learned; AGREEMENT HELD through crash + competitor
```

**The counterfactual.** Had P2 skipped the adopt-highest rule and proposed its own "cmd-B", it would have gotten "cmd-B" accepted by a majority at ballot (2,2) — and now the system would have chosen *both* "cmd-A" (ballot 1) and "cmd-B" (ballot 2): a flat agreement violation, split-brain. The entire trace turns on step 6, where the rule forces P2 to surrender its own value. That single rule, backed by durable acceptor state and quorum intersection, is Paxos.

**Why the crash timing didn't matter.** Notice how robust the outcome was to *when* P1 crashed. It crashed after achieving a majority of accepts (so "cmd-A" was chosen) but before informing anyone. Yet the value survived — not because anyone remembered P1's *intent*, but because the *acceptors' durable state* recorded the acceptance, and quorum intersection guaranteed P2 would encounter it. This is the deep robustness of Paxos: it does not rely on any proposer surviving, or on any decision being *announced* — it relies only on the durable, majority-held record of what was accepted. Had P1 crashed one step *earlier* (after only one acceptor accepted, not a majority), "cmd-A" would *not* have been chosen, and P2 would have been free to choose "cmd-B" — also correct, because nothing was chosen yet. The protocol does exactly the right thing at every crash point: it preserves whatever was chosen and permits new choices for whatever wasn't. Trace the alternative crash timings yourself; the protocol is correct at each.

**The learning gap made concrete.** Between steps 3 and 6, "cmd-A" was *chosen* but *not learned* by anyone — P1 crashed before announcing, and P2 had not yet run its Phase 1. During this window, if you asked "what value has been decided?", no single node could tell you, yet the answer was already determined ("cmd-A") by the durable majority. This is the choosing/learning gap in its purest form, and the trace shows why it is benign: the chosen value cannot be lost (it is durably in a majority) and *will* be re-discovered by the next proposer's Phase 1. A system built on Paxos must understand that "decided" is a property of the acceptor set's durable state, not an event anyone necessarily witnessed — and must re-discover such decisions on leader takeover rather than assuming they were announced.

---

## 7c. Real-world case studies

### 7c.1 Google Chubby — Paxos as a lock service

The case studies below ground Paxos in real systems. Each illustrates a specific facet: Chubby for productizing Paxos, Spanner for scaling it, Cassandra for the cost of leaderlessness, and "Paxos Made Live" for the paper-to-production gap. Read them as evidence that Paxos is not a museum piece but the working core of infrastructure you use daily.

Google's **Chubby** (Burrows, 2006) is the canonical production Paxos deployment, and its engineering lessons are gold. Chubby implements a small, strongly-consistent file/lock service backed by a Paxos-replicated log across (typically) five replicas. The design choices reveal what matters in practice: Chubby elects a *master* (stable leader / distinguished proposer) via Paxos and grants it a *lease*, so almost all traffic is Multi-Paxos steady-state (one round-trip) rather than full two-phase Paxos. The Chubby team famously reported that *building a correct Paxos implementation from the paper was far harder than expected* — they had to fill in numerous details (disk corruption handling, membership changes, master leases, aggressive testing) the paper left abstract. This experience directly motivated Raft: the difficulty of implementing Paxos correctly, even by Google engineers, was evidence the field needed a more prescriptive algorithm. Chubby's other enduring lesson is that most consensus usage is *coarse-grained* (leader election, config, held for hours), which validates optimizing hard for the stable-leader path.

Chubby's master-lease mechanism deserves a closer look because it foreshadows the distributed-locks file. The Chubby master holds a *lease* — a time-bounded grant of leadership — renewed by continued Paxos agreement. Clients cache the master's identity and can read from the master during its lease without a full Paxos round, dramatically cutting read latency. But the lease introduces exactly the clock-and-pause hazard the locks file will dwell on: if the master's lease expires (because it paused, or the network delayed renewals) while it still *believes* it holds the lease, and a new master is elected, you could momentarily have two masters. Chubby handles this with careful lease-timing (the master stops serving before it *could* have lost the lease, accounting for clock uncertainty) and with sequence numbers on lock grants — an early production instance of *fencing tokens*. Studying Chubby is thus a preview of nearly every theme in Phase 4: Paxos underneath, leases for performance, and fencing for safety against the lease's inherent risk.

Chubby's history also offers a cautionary organizational lesson. Because Chubby was so reliable and so easy to use, teams across Google came to depend on it for far more than its designers intended — using it as a general name service, a config store, even (against advice) a pub-sub-like notification system via its file-change watches. The result was that Chubby became a critical single dependency whose outages could cascade widely, and the team had to invest in aggressive protection (caching, rate limiting, teaching users to degrade gracefully). The lesson generalizes: a well-built consensus/coordination service is *so useful* that it attracts more load and more critical dependencies than anticipated, so its capacity, availability, and blast radius must be managed deliberately. This foreshadows the coordination-services file, where the same dynamic recurs with ZooKeeper and etcd — the very reliability of these services makes them load-bearing in ways that demand careful operational stewardship.

### 7c.2 Google Spanner — Paxos groups at global scale

**Spanner** runs a separate Paxos group per data shard ("Paxos group"), each replicating that shard's log across datacenters, often globally. This sharded-Paxos architecture is how Spanner scales consensus: rather than one giant Paxos group (which would bottleneck), thousands of independent groups each run Multi-Paxos for their slice of data. Spanner layers two-phase commit *across* Paxos groups for cross-shard transactions — a concrete instance of the §4.5 pattern "make 2PC fault-tolerant by backing its participants with Paxos." Spanner also famously combines Paxos with *TrueTime* (bounded-uncertainty clocks) to provide external consistency (linearizability) globally. The lesson: Paxos is the *replication* primitive, and large systems compose *many* Paxos groups plus higher-level protocols (2PC, TrueTime) to build a globally-consistent database. Paxos is a building block, not the whole building.

The *sharding* insight from Spanner is worth generalizing because it is how consensus scales at all. A single Paxos/Raft group has a throughput ceiling — every decision goes through one leader and one quorum round-trip, so one group can do only so many operations per second regardless of cluster size (adding nodes to *one* group makes it *slower*, not faster, since quorums grow). The way to scale is *horizontal*: partition the data into many shards, run an *independent* consensus group per shard, and let them operate in parallel. A thousand Paxos groups do a thousand times the throughput of one. The price is that operations spanning multiple shards now need cross-shard coordination (2PC across the groups), which is more expensive — hence the design pressure to keep transactions within a single shard where possible. This "many small consensus groups, not one big one" pattern is universal: Spanner, CockroachDB, TiDB, and YugabyteDB all shard into per-range Raft/Paxos groups. Understanding *why* (single-group throughput is capped) is essential to designing any large consensus-backed system.

Spanner's use of TrueTime alongside Paxos is worth one more note because it clarifies the division of labor. Paxos handles *agreement and replication* — getting a majority of replicas to agree on each log entry per shard. TrueTime handles *ordering across shards* — assigning globally-meaningful timestamps (with bounded uncertainty) so that transactions touching different Paxos groups can be ordered consistently worldwide. Neither replaces the other: Paxos does not order across independent groups, and TrueTime does not replicate. Spanner composes them — Paxos within a shard, TrueTime across shards, 2PC to make cross-shard transactions atomic — into a globally-consistent database. The lesson is that a real system layers several distinct mechanisms, each solving one problem well, rather than expecting one algorithm to do everything. Paxos is one essential layer, not the whole stack.

### 7c.3 Apache Cassandra — Paxos for lightweight transactions

**Cassandra** is primarily an eventually-consistent (AP) store, but it offers **lightweight transactions (LWT)** — linearizable compare-and-set — implemented with basic Paxos per partition key. This is a fascinating case because Cassandra deliberately uses *basic* (not Multi-) Paxos: each LWT runs the full four-round-trip Paxos (prepare, read, accept, commit), which is why LWTs are dramatically slower than normal Cassandra writes and the docs warn to use them sparingly. Cassandra's choice illuminates the cost tradeoff: without a stable leader (Cassandra is leaderless by design), you pay full basic-Paxos cost every time. It is a real-world demonstration of *why* Multi-Paxos's stable leader matters — Cassandra's leaderless architecture forecloses that optimization, so its Paxos path is correspondingly expensive. When you see LWT latency numbers, you are seeing the price of basic Paxos without leadership amortization.

Cassandra's decision is a deliberate architectural tradeoff, not a mistake, and understanding *why* they chose leaderless-plus-basic-Paxos is instructive. Cassandra's core value proposition is *symmetric, always-available, eventually-consistent* storage — no special leader nodes, every replica equal, no single point of coordination for normal writes. Introducing a stable Paxos leader per key would violate that symmetry and add leader-election and failover machinery to a system built to avoid exactly that. So for the *occasional* need for linearizable compare-and-set (e.g., "claim this username if not taken"), Cassandra bolts on basic Paxos, accepting its higher cost as the price of not disturbing the leaderless architecture. The lesson is that the "right" consensus design depends on the *surrounding system's values*: a leaderful system (Spanner) amortizes Phase 1 for cheap consensus; a leaderless system (Cassandra) pays full price to preserve symmetry. There is no universally-best choice, only choices appropriate to the system's priorities — and Cassandra's LWT is a clear, real-world illustration of the tradeoff.

### 7c.4a Neptune/etcd/ZooKeeper — the Raft-and-Zab reaction to Paxos

Worth noting as a case study is what the industry did *in reaction* to Paxos's difficulty: it largely moved to Raft and Zab for new systems. **etcd** and **Consul** chose Raft explicitly for its understandability, and their widespread adoption (etcd is the datastore behind Kubernetes) is a market verdict that "same guarantees, easier to implement correctly" was worth switching for. **ZooKeeper**'s Zab protocol, developed before Raft, is a Paxos-family atomic-broadcast protocol tuned for the primary-backup, high-read workload of a coordination service. The pattern across all three is telling: rather than implement raw Paxos, teams either chose a more prescriptive algorithm (Raft) or a specialized variant (Zab), and then *packaged it behind a service* so applications never touch consensus at all. This is the ultimate lesson of Paxos's difficulty — the industry responded not by getting better at implementing Paxos, but by *not implementing consensus in application code* and instead depending on a small number of expertly-built coordination services. When you use etcd or ZooKeeper, you are consuming the collective decision that Paxos-family consensus is too subtle to reinvent per-application.

### 7c.4 The "Paxos Made Live" lessons — from paper to production

Google's paper *"Paxos Made Live: An Engineering Perspective"* (Chandra, Griesemer, Redman, 2007) is a candid account of turning Paxos into Chubby, and its catalog of gaps between the algorithm and a working system is required reading. Among the lessons: the pure algorithm assumes reliable disks, but real disks corrupt data, so they added checksums and treated corruption as a form of failure; the algorithm is single-decree, but a real system needs Multi-Paxos plus log management, snapshotting, and truncation; membership changes needed careful design; and above all, *testing* consensus is extraordinarily hard, requiring extensive fault injection and later formal methods. The paper's overarching message — that a proven algorithm is only the *starting point* for a correct system, with vast engineering between it and production — is why AGENTS.md counsels using battle-tested libraries rather than implementing consensus yourself. The gap "Paxos Made Live" documents is exactly the gap that swallows home-grown implementations.

The paper's discussion of *testing* is especially valuable and often overlooked. The Google team found that ordinary testing was hopelessly inadequate for a consensus system, because the dangerous behaviors only emerge under rare, specific interleavings of failures and message timings that random testing almost never hits. Their response was to build a *deterministic simulation* infrastructure — inject a controllable clock and network, then systematically explore failure scenarios (crashes at every point, message drops, reorderings, partitions) — which is precisely the testing philosophy AGENTS.md mandates ("deterministic simulation testing" with fault injection). They also invested in *formal methods* (TLA+), specifying the protocol and model-checking its invariants. The takeaway for any engineer touching consensus: if you cannot test it with deterministic fault injection and, ideally, verify its invariants formally, you almost certainly have latent safety bugs you have not triggered yet. The rarity of the triggering conditions is exactly what makes consensus bugs so dangerous — they lurk undetected until the one production incident that hits the right interleaving.

A final "Paxos Made Live" lesson concerns *expressing the algorithm in code*. The team noted that the gap between the pseudocode of a paper and a robust, maintainable implementation is enormous — handling all the edge cases (out-of-order messages, retries, duplicate delivery, partial failures) turns a page of pseudocode into thousands of lines of carefully-tested code. They advocated building a clear state-machine specification and generating or structuring the code around it, to keep the implementation auditable against the spec. This is why mature consensus libraries are large, heavily-tested, and slow-changing: the essential complexity is real, and shortcuts reintroduce the very bugs the algorithm was proven to avoid. It is the definitive rebuttal to "Paxos is just a page of pseudocode, how hard can it be?"

---

## 8. Common pitfalls & gotchas

The gotchas below apply both to *implementing* Paxos (which you should generally avoid for production) and to *operating and integrating* it (which most engineers actually do). Read them as a checklist: for each, ask "does my system — or the library I depend on, used the way I'm using it — avoid this?" Several of the operator-level pitfalls (even cluster sizes, reading from non-leaders, out-of-order application) can bite you even when the underlying consensus library is flawless, because they concern how you *deploy and use* consensus, not how it is implemented.

The mistakes below are ordered from most common to most subtle. Almost all are *silent safety violations* or *liveness stalls* rather than clean errors — the signature danger of consensus. Notice how many stem from breaking the durable-state discipline or misunderstanding the adopt-highest rule.

These pitfalls are exactly why "Paxos Made Live" concluded that implementing Paxos correctly is far harder than reading the paper suggests, and why the overwhelming recommendation is to use a battle-tested library. Each item below is a real bug that has appeared in real implementations, and each produces silent corruption or baffling stalls rather than a clean crash. If you do implement Paxos (for learning, ideally), treat this list as a test checklist: write a fault-injection test that specifically triggers each scenario and confirm your implementation survives it. The ones involving durable-state ordering (items 1, 8) and the adopt-highest rule (item 2) are the most catastrophic, because they violate safety silently and irrecoverably.

1. **Not persisting acceptor state before replying.** The #1 correctness bug. An acceptor that replies `Promise` or `Accepted` before the disk write completes can, after a crash-restart, forget its promise/acceptance and violate the quorum-intersection argument — leading to two values being chosen. Persist `promisedNum`, `acceptedNum`, `acceptedValue` *before* the reply, always.

2. **Skipping or mis-implementing the adopt-highest-accepted rule.** A proposer that runs Phase 1 but then proposes its *own* value regardless of reported history overwrites chosen values — a direct agreement violation. The proposer must adopt the value with the *highest reported accepted number*, not any accepted value, and not its own if any accepted value exists.

3. **Non-unique proposal numbers.** If two proposers can use the same ballot number for different values (e.g., a shared timestamp without a proposer-ID tiebreaker), the total order becomes ambiguous and P2 can be violated. Always fold the proposer ID into the ballot to guarantee uniqueness.

4. **Using even-sized acceptor sets.** As in all quorum systems, even sizes waste a node and increase tie/duel likelihood without adding fault tolerance. Use odd numbers (3, 5, 7).

5. **Ignoring dueling-proposer livelock.** Deploying multi-proposer Paxos without a distinguished leader (or randomized backoff) invites livelock where proposers perpetually invalidate each other. Elect a stable leader for liveness; randomize retry backoff.

6. **Assuming the proposer always gets its own value.** A correct caller must handle `Propose` returning a *different* value than requested (because a value was already chosen). Callers that assume otherwise mis-handle the common failover case.

7. **Getting reconfiguration wrong.** Naively swapping the acceptor set can create two disjoint majorities under old/new configs, causing split-brain. Reconfiguration must be a Paxos-decided value with a bounded concurrency window (α) or equivalent, never an out-of-band change.

8. **Forgetting durable proposer round numbers.** A proposer that restarts and reuses a ballot number causes spurious rejections (liveness) and can, if durability is truly broken, disturb the total order. Persist the round monotonically.

9. **Confusing "accepted" with "chosen."** A value accepted by *one* acceptor is not chosen; it is chosen only when a *majority* accept it at some ballot. Treating a single acceptance as a decision is a serious safety error.

10. **Confusing "chosen" with "learned."** A value can be chosen (majority holds it) without anyone yet *knowing*, as in the §7b trace where P1 crashes. Systems must be able to *re-discover* chosen values (via a new proposer's Phase 1), not assume the choosing was announced.

11. **Letting a stale leader keep proposing after being out-promised.** A leader whose ballot has been superseded (a new leader ran Phase 1) will have its accepts rejected; it must detect this and *step down* rather than retry blindly, or it contributes to a duel.

12. **Running basic Paxos on the hot path.** Basic Paxos costs two round-trips per decision; using it (rather than Multi-Paxos with a stable leader) for high-throughput workloads is needlessly slow. Amortize Phase 1 via a leader; batch and pipeline Phase 2.

13. **Assuming disks and messages are perfect.** Real deployments must handle disk corruption (checksums), message loss/duplication (idempotent handlers), and reordering — gaps the pure algorithm omits, per "Paxos Made Live."

14. **Reading from a non-leader without a lease.** A stale replica can serve an out-of-date read (a linearizability violation) if reads bypass the leader/consensus. Serve linearizable reads from the leader under a valid lease, or through a quorum read.

15. **Applying log entries out of order to the state machine.** Even though Multi-Paxos may *choose* slots out of order, the state machine must *apply* them strictly in order — slot 7 cannot be applied until 5 and 6 are also chosen and applied. Applying out of order corrupts the deterministic replay and diverges replicas. Buffer chosen-but-not-yet-applicable entries until the gap fills.

16. **Assuming Fast/Generalized/EPaxos "just works" like basic Paxos.** The Paxos variants relax different constraints and introduce their own subtleties (larger quorums, collision recovery, dependency tracking). Treating a variant as a drop-in with the same reasoning as basic Paxos leads to safety bugs. Each variant has its own correctness argument that must be understood before use.

---

## 9. Best practices & when to use vs. not

Good Paxos practice is about *using a battle-tested implementation*, *optimizing the stable-leader path*, and *never compromising the durable-state and adopt-highest disciplines*. The guidance below distills the file.

The overriding meta-guidance, stated once more because it matters most: for production, prefer a battle-tested implementation (a Raft library or a coordination service) over rolling your own Paxos. The subsections below assume you have decided consensus is warranted and are choosing *which* consensus and *how* to deploy it; they are not an encouragement to hand-write Paxos, which "Paxos Made Live" and decades of incidents warn against.

Consensus is also not something to sprinkle liberally. Because each decision costs a quorum round-trip, the discipline is to route *only* the minimal must-be-consistent state (leadership, configuration, small metadata, sequence allocation) through Paxos, and keep bulk, high-volume data on cheaper paths fenced by consensus-managed epochs. A design that puts every write through Paxos will be correct but slow; a design that puts *nothing* through consensus will be fast but prone to split-brain. The art is drawing the line precisely, and it is the same judgment emphasized in file 01.

### 9.1 Use Paxos (or a Paxos-family algorithm) when...
- You need a replicated log / replicated state machine with strong consistency
- You need fault-tolerant leader election or configuration agreement
- You need linearizable operations that survive minority failures and partitions
- You are building on a platform (Chubby, Spanner-like) where Paxos is the native primitive
- You need the *most general* consensus kernel and are prepared to implement it carefully (rare)

### 9.2 Prefer an alternative when...
- **Understandability/implementability matters most** — choose **Raft**; it gives the same guarantees with a more prescriptive, easier-to-verify design
- **You just want a coordination service** — use **etcd or ZooKeeper**; don't implement consensus at all
- **Eventual consistency suffices** — use Dynamo-style replication or CRDTs; Paxos's cost is unjustified
- **You need atomic commit across shards** — use 2PC *backed by* consensus, not raw Paxos
- **The data is high-volume and needs no total order** — keep it off the consensus path

A useful reframing of the "when to use" question: Paxos (and consensus generally) is the right tool when the *cost of disagreement* is high — when two nodes holding different values, or two leaders acting at once, would corrupt data or violate a critical invariant. It is the wrong tool when disagreement is *cheap to reconcile* — when eventual convergence via CRDTs or last-writer-wins is acceptable, the coordination cost of consensus is pure overhead. Framing the decision as "how expensive is disagreement here?" rather than "do I want strong consistency?" often clarifies borderline cases, because it focuses attention on the actual business consequence rather than an abstract consistency preference.

Another framing worth internalizing: consensus buys you *linearizability* (operations appear to take effect atomically in a single global order) at the price of *availability during partitions* and *latency during normal operation*. If your application genuinely needs linearizability — a unique leader, a monotonic counter, a config everyone agrees on — that price is worth paying, and Paxos is how you pay it. If it does not, you are buying an expensive guarantee you will not use. Being honest about whether each piece of state truly needs linearizability, rather than defaulting to "strong is safer," is the discipline that keeps consensus-backed systems both correct and fast.

### 9.3 Tips
- **Do not implement Paxos yourself for production.** Use a mature library or a coordination service. If you must implement, follow "Paxos Made Live" and test with aggressive fault injection and formal methods.
- **Always run Multi-Paxos with a stable leader** to collapse steady state to one round-trip; only fall back to full two-phase on failover.
- **Persist acceptor state (and proposer round) before replying** — non-negotiable for crash-recovery safety.
- **Use odd acceptor counts** (3, 5, 7) and spread them across failure domains.
- **Batch and pipeline Phase 2** to amortize round-trip latency across many commands.
- **Serve linearizable reads via a leader lease** or quorum read, never from an arbitrary replica.
- **Handle reconfiguration as a Paxos-decided value** with a bounded concurrency window; never swap acceptors out-of-band.
- **Add randomized backoff** to proposer retries to avoid dueling-proposer livelock even without a perfect leader-election mechanism.
- **Checksum on-disk state and treat corruption as failure**, per Chubby's hard-won lessons.

### 9.4 A decision checklist
Before choosing Paxos, ask: (1) *Do I truly need strong consistency here, or would eventual do?* (2) *Would Raft's understandability serve me better for the same guarantees?* (3) *Can I use an off-the-shelf coordination service instead of implementing anything?* (4) *If implementing, do I have the testing rigor (fault injection, formal methods) that "Paxos Made Live" shows is necessary?* (5) *Have I designed the stable-leader path, durable state, and reconfiguration explicitly?* Honest answers usually point away from a from-scratch Paxos and toward Raft or a coordination service — which is almost always the right call.

### 9.5 Reading the numbers back

Once a Paxos-based system is running, a few metrics reveal its health. *Leader changes per hour*: frequent changes indicate election instability (timeouts too tight, or an unstable network) and mean you are paying the expensive Phase-1/log-repair cost repeatedly instead of amortizing it. *Proposal retry rate / aborted phases*: a high rate signals contention (dueling proposers) that leadership or backoff should be suppressing. *Commit latency tail (p99)*: reveals slow followers dragging quorum round-trips. *Log-repair duration on failover*: how long a new leader takes to scan and complete partial slots — a long repair means slow failover and a longer unavailability window. These metrics let you distinguish a healthy, well-amortized Multi-Paxos (rare leader changes, low retries, tight latency) from one thrashing near its liveness limits. Reading them turns the consensus layer from a black box into an observable subsystem you can tune before it becomes an incident.

### 9.6 Paxos or Raft?

The most common decision this file informs is "Paxos or Raft?" — and for the vast majority of teams, the answer is **Raft** (or, better, an off-the-shelf Raft-based service like etcd). Raft provides the same guarantees with a prescriptive, well-specified design that is markedly easier to implement correctly and to reason about, precisely because its authors set out to fix Paxos's understandability problem. Choose Paxos over Raft only when you have a specific reason: you are on a platform where Paxos is the native primitive (some Google-lineage systems), you need a Paxos variant's specific property (EPaxos's leaderless geo-latency, Flexible Paxos's quorum tradeoffs), or you are extending an existing Paxos codebase. For greenfield work needing consensus, "use Raft, via a library" is the default, and the burden of proof is on choosing anything else. Understanding Paxos deeply, as this file aims to teach, is still valuable — it is the conceptual foundation that makes Raft comprehensible — but *deploying* raw Paxos should be a deliberate, justified exception.

---

The decision guidance above can be summarized in one line: *understand Paxos, deploy Raft (or a service).* Understanding Paxos gives you the conceptual foundation; deploying a tested implementation gives you correctness you did not have to re-earn. That division — deep understanding, delegated implementation — is the mature posture toward consensus.

## 10. Glossary

The terms below recur constantly in the Paxos literature and in the code of every Paxos-family system. Aim to attach to each not just a definition but a concrete picture from this file — "chosen" as "a majority durably holds it," "adopt-highest" as the §6.2 diagram, "ballot" as the monotonic ratchet. A term you can only recite but not connect to the safety argument is not yet fully yours.

| Term | Definition |
|---|---|
| **Paxos** | A family of protocols solving consensus under crash faults and asynchrony |
| **Basic (single-decree) Paxos** | Paxos deciding a single value via two phases |
| **Multi-Paxos** | Paxos over a sequence of slots (a log), with an amortized stable leader |
| **Proposer** | Role that drives the two phases and advocates a value |
| **Acceptor** | Role that votes and stores durable state; the fault-tolerant memory |
| **Learner** | Role that discovers the chosen value |
| **Proposal / ballot number** | The totally-ordered, per-proposer-unique logical clock of Paxos |
| **Prepare / Promise** | Phase 1: reserve a number and learn accepted history |
| **Accept / Accepted** | Phase 2: commit a value; a majority makes it chosen |
| **Chosen** | A value accepted by a majority of acceptors (a distributed fact) |
| **Learned** | The state of a node *knowing* a value is chosen |
| **P2 (invariant)** | If v is chosen, every higher-numbered chosen proposal has value v |
| **Adopt-highest rule** | Proposer must use the highest-numbered already-accepted value |
| **Quorum intersection** | Any two majorities share a member — the safety basis |
| **Distinguished proposer** | The single active proposer (leader) used to avoid duels |
| **Dueling proposers** | Livelock where proposers repeatedly invalidate each other's Phase 2 |
| **Stable leader** | A proposer that ran Phase 1 once and drives Phase 2 alone thereafter |
| **Reconfiguration** | Safely changing the acceptor set, itself decided via Paxos |
| **Concurrency window (α)** | Bound on how far ahead a leader proposes, for safe reconfiguration |
| **Distinguished learner** | A learner acceptors report to, reducing message count |
| **StableStore** | Durable storage for acceptor/proposer state surviving crashes |
| **Viewstamped Replication** | A Paxos-equivalent protocol developed independently (Oki & Liskov) |
| **Fast Paxos** | Variant saving a message delay via direct client proposals; needs larger quorums |
| **EPaxos (Egalitarian Paxos)** | Leaderless Paxos variant with per-command dependency ordering |
| **Flexible Paxos** | Result showing only Phase-1/Phase-2 quorums must intersect |
| **Master lease** | A time-bounded leadership grant enabling fast leader-served reads |
| **Log repair** | New leader's Phase-1 scan completing partially-accepted slots |
| **Pipelining** | Proposing later slots before earlier ones commit, overlapping round-trips |
| **Batching** | Packing many commands into one proposal/message to amortize cost |
| **Slot / instance** | One position in the Multi-Paxos log, each a Paxos decision |

The glossary above is worth revisiting after each reading of the file; terms like "chosen vs. learned" and "adopt-highest" carry precise meanings that casual usage blurs, and the whole safety argument depends on that precision.

---

## 11. Further reading

The resources below range from the foundational (and famously difficult) original papers to practitioner-oriented treatments and the production-experience reports that reveal what the papers omit. Pick according to your goal, guided by the notes that follow.

- **Lamport (1998), *The Part-Time Parliament*** — The original Paxos paper, told as a Greek-parliament allegory; famously hard.
- **Lamport (2001), *Paxos Made Simple*** — The essential clarification; read this first. Focus on the P1/P2 invariants.
- **Chandra, Griesemer & Redman (2007), *Paxos Made Live: An Engineering Perspective*** — Google's account of implementing Paxos in Chubby; the gap between paper and production.
- **Burrows (2006), *The Chubby Lock Service*** — How Paxos becomes a usable lock/config service.
- **Corbett et al. (2012), *Spanner: Google's Globally-Distributed Database*** — Paxos groups plus TrueTime plus 2PC at global scale.
- **Ongaro & Ousterhout (2014), *In Search of an Understandable Consensus Algorithm (Raft)*** — Motivated largely by Paxos's difficulty; read to contrast.
- **Oki & Liskov (1988), *Viewstamped Replication*** — An independently-discovered Paxos equivalent; illuminating for its different framing.
- **Howard, Malkhi & Spiegelman (2016), *Flexible Paxos*** — Shows only Phase-1/Phase-2 quorums must intersect, enabling quorum flexibility.
- **Van Renesse & Altinbuken (2015), *Paxos Made Moderately Complex*** — A careful, complete pseudocode treatment of Multi-Paxos.
- **Kleppmann, *Designing Data-Intensive Applications*, Ch. 9** — Practitioner-level context for Paxos and consensus.

Read *Paxos Made Simple* for the core, then *Paxos Made Live* for what production requires, then *Paxos Made Moderately Complex* if you must implement Multi-Paxos. Contrast with the Raft paper to see the same ideas packaged for understandability.

A word of encouragement about the primary sources: *Paxos Made Simple* is short but demands active reading — work through its P1/P1a/P2/P2a/P2b/P2c invariant refinements with pen in hand, because the whole paper is a sequence of "here is an invariant; here is why it's not quite enough; here is the strengthened version." That refinement structure *is* the derivation of the algorithm, and following it is how you truly understand why each rule exists. Do not expect to absorb it in one pass; like FLP, it rewards repeated reading. Use this file's §5 and §7b as scaffolding for the paper's terser treatment, and the paper as rigor for this file's intuition.

---

Before the questions, a study tip specific to Paxos: nearly every question about Paxos correctness can be answered by returning to the three pillars — *durable acceptor state*, *quorum intersection*, and the *adopt-highest rule* — and asking how they interact in the scenario. If you find yourself confused by a Paxos question, do not reach for memorized message flows; instead ask "what does the acceptor durably remember?", "which quorums must overlap here?", and "what value is the proposer forced to adopt?". These three questions dissolve most confusion, because the entire safety argument is built from exactly these three ingredients.

## 12. Test your understanding

Work these before peeking. Conceptual questions test the *why*, applied the *how*, interview the crisp explanation. Paxos in particular rewards the discipline of reasoning through the safety argument yourself — most of these questions can be answered by returning to the three pillars (durable acceptor state, quorum intersection, adopt-highest rule) and asking how they interact in the given scenario.

### Conceptual questions

The conceptual questions probe whether you understand *why* Paxos's mechanisms are necessary, not just *what* they are. For each, try to answer in terms of the three pillars (durable state, quorum intersection, adopt-highest) before reading the provided answer — the ability to derive the answer from the pillars, rather than recall it, is the mark of real understanding.

1. Why must a proposer adopt the *highest-numbered* already-accepted value it learns in Phase 1?

<details><summary>Answer</summary>
Because a value that has been chosen (accepted by a majority) will be reported by at least one acceptor in any Phase-1 majority (quorum intersection), and the safety argument shows that the highest-numbered accepted value among the reports is necessarily the chosen one (or itself destined to be it). Adopting the highest ensures the proposer never overwrites a value that could already be chosen, preserving P2. Adopting a *lower* accepted value, or its own value, could contradict a chosen value. The reason it must be the *highest* specifically is that acceptors may report stale values from proposals that were started but never chosen; adopting the highest-numbered report is the conservative choice guaranteed to be at least as recent as any chosen value. And the reason it is *safe* even to adopt a value that turns out not to have been chosen is that Paxos only needs to avoid *contradicting* chosen values, not to precisely identify them — carrying a not-yet-chosen value forward simply gets it chosen now, a valid outcome.
</details>

2. Explain why Paxos is safe even with many concurrent proposers.

<details><summary>Answer</summary>
Every proposer is bound by the same adopt-highest-accepted rule and every accept requires a majority. Quorum intersection guarantees any proposer's Phase-1 majority sees any chosen value, so all proposers are forced to carry a chosen value forward. Concurrency can cause dueling-proposer livelock (a liveness problem) but can never cause two different values to be chosen (safety is preserved regardless of how many proposers run). This is the deepest and most reassuring property of Paxos: you cannot break its safety by running too many proposers, by network chaos, by ill-timed crashes, or by any combination — the worst any of these can do is *stall* progress, never *corrupt* the decision. That is precisely the "safety unconditional, liveness conditional" contract, and it is why leader election in Paxos is only a liveness optimization, not a safety requirement.
</details>

3. What is the difference between a value being "chosen" and "learned"?

<details><summary>Answer</summary>
"Chosen" is a distributed fact: a majority of acceptors have accepted the value at some ballot. It happens atomically in the global state but may not be known to any single node at that instant. "Learned" is when a node *discovers* the value is chosen, by collecting a majority of acceptance notifications. A value can be chosen without yet being learned (e.g., if the proposer crashes after achieving a majority but before announcing), which is why systems must be able to re-discover chosen values.
</details>

4. Why does Phase 1 exist at all? What would break without it?

<details><summary>Answer</summary>
Phase 1 does two things: it reserves the proposal number (so lower-numbered proposals can no longer be chosen) and it harvests any already-accepted values so the proposer can adopt them. Without it, a proposer would blindly propose its own value in Phase 2, potentially overwriting a value another proposer already got chosen — a direct agreement violation. Phase 1 is what makes the adopt-highest rule possible and thus what protects P2. In Multi-Paxos, Phase 1 is amortized (run once per leadership term rather than per decision), which is why it seems to "disappear" in steady state — but it is still there, doing its reserve-and-learn job at each leadership change, where it also serves as log repair. So Phase 1 is never truly optional; it is merely amortized away in the common case, and it returns in full force (as election plus repair) whenever leadership changes.
</details>

### Applied questions

The applied questions put you in concrete scenarios — specific acceptor sets, specific failures — where you must trace the protocol and predict outcomes. These are the closest to real debugging, where you have logs showing a particular state and must reason about what is safe and what happened. Practice tracing them on paper; the skill of "given this durable state and these quorums, what can and cannot have happened?" is exactly what you need when diagnosing a real consensus incident.

5. In a 5-acceptor cluster, a value was accepted by acceptors {A1, A2, A3} at ballot 4. A new proposer runs Phase 1 and its majority is {A3, A4, A5}. Is the chosen value guaranteed to survive? Why?

<details><summary>Answer</summary>
Yes. The new proposer's majority {A3, A4, A5} intersects the accepting majority {A1, A2, A3} at A3. A3 reports the accepted value at ballot 4 in its Promise reply. Since ballot 4 is the highest accepted value the proposer sees (A4, A5 have nothing), the adopt-highest rule forces the proposer to re-propose that value. Quorum intersection guarantees the overlap, so the chosen value always survives.
</details>

6. Describe how Multi-Paxos avoids running Phase 1 for every log entry.

<details><summary>Answer</summary>
A proposer runs Phase 1 *once* with a ballot number covering *all future slots*, becoming the stable leader. Having established precedence for that ballot across all slots, it can drive Phase 2 alone for each new slot with a single round-trip — no per-slot prepare. Phase 1 only re-runs on leadership change, where it also repairs any partially-accepted slots (adopt-highest per slot). This collapses steady-state cost from two round-trips to one.
</details>

7. How would you make Cassandra's leaderless LWT faster, and what would you give up?

<details><summary>Answer</summary>
You would introduce a stable leader (Multi-Paxos) so the prepare phase is amortized, cutting the per-operation round-trips. But that gives up Cassandra's leaderless, symmetric architecture — you would need leader election, failover, and the leader becomes a per-key coordination point. Cassandra's design deliberately keeps leaderlessness (for availability and operational simplicity) at the cost of full basic-Paxos latency per LWT; the tradeoff is intrinsic.
</details>

### Interview questions

The interview questions rehearse the crisp, out-loud explanations you would give in a technical discussion. The goal is not just correctness but *clarity under time pressure* — being able to walk someone through the safety argument or a takeover scenario in a minute or two, hitting the key points (quorum overlap, adopt-highest, durable state) without getting lost. Practice saying these answers aloud; the ability to explain Paxos clearly is itself a strong signal of understanding, and it is exactly what these questions probe.

8. Walk me through why two different values can never both be chosen in Paxos.

<details><summary>Answer</summary>
Suppose value v is chosen at ballot m (accepted by a majority M). Consider any higher ballot n > m that also gets chosen. Its proposer ran Phase 1 with a majority that must intersect M (quorum intersection), so it heard v reported as accepted. By the adopt-highest rule, it proposed v (an inductive argument shows the highest accepted value it sees is v). So the value chosen at n is also v. By induction over all ballots ≥ m, every chosen value is v — two different values cannot both be chosen. This is invariant P2, and it rests entirely on quorum intersection plus the adopt-highest rule.
</details>

### Interview questions (continued)
9. In Multi-Paxos, why can a new leader not simply start proposing new commands immediately after winning an election?

<details><summary>Answer</summary>
Because the previous leader may have gotten some entries chosen (or partially accepted) that the new leader has not yet learned. The new leader must first run Phase 1 across all slots to discover any partially-accepted values (via quorum intersection) and complete them consistently (adopt-highest per slot) — this is log repair. Only after repairing can it safely append new commands, because otherwise it might create a gap or contradict a value the old regime chose. "Learn what may already be committed before adding anything new" is the essence of safe leader takeover.
</details>

10. Why does Paxos need durable storage even though the crash-stop model says crashed nodes never return?

<details><summary>Answer</summary>
Real nodes operate in the crash-*recovery* model — they restart. A restarted acceptor that forgot its promises or acceptances could accept something it had promised to reject, breaking quorum intersection and allowing two values to be chosen. So `promisedNum`, `acceptedNum`, and `acceptedValue` must be persisted before replying, so that a restarted acceptor honors its prior commitments. The pure crash-stop model is a simplification; production requires crash-recovery, which requires stable storage.
</details>

### Advanced / stretch

The stretch questions push toward the formal (P2's inductive proof), the variant landscape (Flexible Paxos), the operationally-tricky (reconfiguration), and the comparative (Paxos vs. Raft log models). These are the questions a distributed-systems specialist should be able to engage with, and working them — even partially — is how you move from "I understand Paxos" to "I can reason about the frontier of consensus design." Do not be discouraged if they are hard; they are meant to stretch, and the attempt itself deepens understanding even when the full answer eludes you.

11. State invariant P2 precisely and sketch its inductive proof from the acceptor rules and quorum intersection.
12. Explain Flexible Paxos: which quorums must intersect, and how does relaxing the rest enable throughput/availability tradeoffs?
13. Design a safe reconfiguration for Multi-Paxos and argue why it cannot create two disjoint majorities for the same slot.
14. Compare Multi-Paxos's out-of-order commitment (with gaps) to Raft's strict in-order log, and explain the safety implications of each choice.

---

## 13. Hands-on exercises

Implement in Go (preferred) or Python, with a deterministic simulator and fault injection; run under `-race`. The exercises build from the acceptor (the safety kernel) through full basic Paxos, dueling proposers, Multi-Paxos, and a replicated store — mirroring the order in which the concepts were introduced. Treat any disagreement between your implementation and expectation as a puzzle: in Paxos, those disagreements almost always reveal a subtle safety-critical detail (a comparison operator, a missing durable write, a skipped adopt-highest) that is exactly what you most need to learn.

### Exercise 1 — Starter: The acceptor
Implement the Paxos acceptor with its three durable fields and the Prepare/Accept handlers. Write tests that verify it never accepts below its promise and always reports its accepted value in Promise.

*Why this matters:* The acceptor is the whole of Paxos safety. Getting its guards and durable-state discipline right — and proving it with tests — is the foundation everything else builds on. Extend it to persist to a file and verify state survives a simulated crash-restart.

### Exercise 2 — Intermediate: Full basic Paxos
Build proposer, acceptor, and learner for basic Paxos over three simulated acceptors. Verify the happy path and, crucially, the adopt-highest case: get a value chosen, then have a second proposer with a higher ballot try to propose a different value and confirm it is *forced* to re-choose the first value.

*Why this matters:* The adopt-highest case is the heart of the algorithm. Watching a second proposer surrender its own value is the moment Paxos safety becomes real. Extend it to inject a crash of the first proposer mid-Phase-2 (as in §7b) and confirm the value still survives.

### Exercise 3 — Intermediate: Dueling proposers
Drive two proposers concurrently with interleaved phases and reproduce the livelock — neither completes both phases. Then add randomized backoff and/or a distinguished leader and show progress resumes.

*Why this matters:* This makes Paxos's FLP-mandated liveness gap tangible and teaches the standard mitigations. Instrument the number of aborted phases and show how backoff/leadership dramatically reduces it. This directly foreshadows Raft's randomized election timeouts.

### Exercise 4 — Advanced: Multi-Paxos with a stable leader
Extend to Multi-Paxos: a leader runs Phase 1 once across all slots, then drives Phase 2 per slot with one round-trip. Handle a leadership change where the new leader must repair partially-accepted slots via per-slot adopt-highest.

*Why this matters:* Multi-Paxos is what real systems use; the log-repair-on-failover is its subtlest part. Building it teaches you that "Phase 1 = election + repair" and cements the connection to Raft. Verify that a value committed by the old leader survives the failover.

### Exercise 5 — Project: A replicated key-value store on Multi-Paxos
Build a small linearizable key-value store: clients send SET/GET to the leader; SETs go through Multi-Paxos to a replicated log; all replicas apply the log deterministically. Support leader failover and serve linearizable reads via a leader lease. Test with partitions, crashes, and message reordering, verifying all replicas converge to identical state.

*Why this matters:* This is the replicated-state-machine payoff — Paxos turned into a useful service. It integrates every concept: durable acceptor state, adopt-highest repair, stable-leader fast path, and linearizable reads. Pay attention to determinism (thread timestamps through the log) and to never serving stale reads. This is the closest exercise to what production consensus systems actually are.

### Exercise 6 — Bonus: Model-check P2 in TLA+
Write a TLA+ (or lightweight state-explorer) model of basic Paxos and have it exhaustively verify the P2 invariant across all interleavings with node crashes. Then deliberately break the adopt-highest rule (propose your own value regardless of history) and watch the checker produce a counterexample where two values are chosen.

*Why this matters:* Paxos's real correctness is established by formal methods, and Lamport (Paxos's author) also created TLA+ precisely for this kind of reasoning. Building even a small model teaches you to think about the *state space* of executions, and seeing a machine-found counterexample to the broken variant is a visceral demonstration of why the adopt-highest rule is not optional. This exercise connects the informal safety argument of §5.5 to the formal verification practice that keeps production Paxos honest.

### Exercise 7 — Bonus: Measure the cost of basic vs. Multi-Paxos
Instrument your implementations to count round-trips per decision under (a) basic Paxos with contending proposers and (b) Multi-Paxos with a stable leader. Plot decisions-per-second against cluster size and contention level.

*Why this matters:* Numbers make the stable-leader optimization concrete. You will see basic Paxos's two-round-trip cost (and worse under contention, due to retries) collapse to one round-trip under a stable leader — quantifying exactly why Multi-Paxos is what production uses. Extending this to add pipelining and batching shows how throughput decouples from per-decision latency, the key to real-world consensus performance.

---

The five (now seven) misconceptions below are the beliefs most likely to cause real trouble — either a subtle safety bug in an implementation or a mistaken architectural decision. Each is a plausible half-truth, which is what makes it dangerous: an obviously-wrong belief gets corrected quickly, but a half-right one survives and eventually bites. As you read, notice how several trace back to the same root error — confusing *basic* Paxos with *Multi*-Paxos, or confusing what needs *safety* with what needs *liveness*.

## 14. Common misconceptions

The misconceptions below trip up even experienced engineers because each is a plausible half-truth. Read slowly; the "wrong" version that sounds reasonable is the one most worth correcting — it is the belief most likely to lead you into a subtle safety bug or a mistaken design decision.

### Misconception 1: Paxos guarantees the proposer's value gets chosen
- ❌ **Wrong:** When you propose a value, Paxos chooses that value.
- ✅ **Right:** Paxos chooses *a* value, which may be a *different* one already on its way to being chosen. A proposer must adopt the highest already-accepted value it learns in Phase 1, so it can end up choosing someone else's value. Callers must handle getting back a value different from what they proposed.

### Misconception 1b: Once a value is accepted by any acceptor, it is decided
- ❌ **Wrong:** As soon as one acceptor accepts a value, that value is the answer.
- ✅ **Right:** A value is *chosen* only when a *majority* of acceptors accept it at some ballot. A single acceptance is provisional and can be superseded by a higher ballot. This is why the §7b trace has "cmd-A" become chosen only when the *second* acceptor accepts (reaching a majority of 2 in a 3-node cluster), not when the first does.

### Misconception 2: Paxos escapes the FLP impossibility
- ❌ **Wrong:** Paxos solves consensus completely, sidestepping FLP.
- ✅ **Right:** Paxos is safe *always* but live only *conditionally* (needs a majority up and enough synchrony for a proposer to finish two phases). It exhibits FLP's liveness gap as dueling-proposer livelock. Like all consensus, it trades unconditional liveness for unconditional safety.

### Misconception 3: An accepted value is a chosen value
- ❌ **Wrong:** Once an acceptor accepts a value, that value is decided.
- ✅ **Right:** A value is chosen only when a *majority* of acceptors have accepted it at some ballot. A single acceptance means nothing on its own; the value could still be superseded. Confusing acceptance with choosing is a serious safety error.

### Misconception 4: You need exactly one leader for Paxos to be safe
- ❌ **Wrong:** Paxos requires a single elected leader or it will violate agreement.
- ✅ **Right:** Paxos is *safe* with zero, one, or many proposers — the adopt-highest rule and quorums guarantee it. A single leader is needed only for *liveness* (to avoid duels). Leader election in Paxos is a best-effort liveness optimization, not a safety requirement — a crucial and often-missed point.

### Misconception 5: Multi-Paxos is a different algorithm from basic Paxos
- ❌ **Wrong:** Multi-Paxos is a separate protocol you learn independently.
- ✅ **Right:** Multi-Paxos *is* basic Paxos applied per log slot, with the single optimization of amortizing Phase 1 across slots via a stable leader. Every safety property comes straight from basic Paxos; Multi-Paxos just adds efficiency and log management on top.

### Misconception 6: Paxos is inherently slower than Raft
- ❌ **Wrong:** Paxos requires two round-trips per decision, so it is fundamentally slower than Raft.
- ✅ **Right:** *Basic* Paxos uses two round-trips, but *Multi-Paxos* (what production uses) amortizes Phase 1 across a leader's tenure, so steady-state cost is *one* round-trip — identical to Raft. The "Paxos is slow" belief confuses basic Paxos with the Multi-Paxos systems actually deployed. Both algorithms have the same fundamental cost: one quorum round-trip per decision in steady state.

### Misconception 7: Paxos needs a perfect failure detector or synchronized clocks
- ❌ **Wrong:** Paxos relies on accurate failure detection or clock synchronization for correctness.
- ✅ **Right:** Paxos's *safety* needs neither — it is safe under fully asynchronous, adversarial timing, with any (even wildly wrong) failure suspicions. Timing/detection affect only *liveness* (avoiding duels, electing a leader). Clocks enter only in optional performance optimizations (leases for fast reads), never in the core safety argument.

---

## 15. Summary and connections

We opened with clerks writing a ledger entry and an auction with strictly-increasing bids. We can now see those analogies precisely: the clerks' "ask around before writing, and adopt any earlier written value" is Phase 1 plus the adopt-highest rule; the auction's "a sale is final only when a majority of auctioneers hold your bid" is choosing-by-majority; and the requirement that bids strictly increase is the ballot-number ratchet. Every whimsical detail of the analogies maps onto a load-bearing mechanism, which is a sign the analogies were doing real work rather than mere decoration.

Paxos is the foundational solution to the consensus problem, and it deserves the reputation of being both profound and difficult — profound because it solves consensus correctly under the harshest realistic conditions, difficult because its minimalism leaves so much to the reader and implementer. This file's aim has been to make the profound part accessible by reading the algorithm backwards from its safety goal, so that every mechanism appears as a forced consequence rather than an arbitrary rule.

Paxos's entire correctness reduces to one invariant — P2: *once a value is chosen, every higher-numbered chosen proposal carries that same value.* The two-phase structure exists to maintain P2: Phase 1 (prepare/promise) reserves a proposal number and, via quorum intersection, harvests any value that might already be chosen; Phase 2 (accept) commits a value that the *adopt-highest-accepted rule* forces to be any already-chosen value. Quorum intersection guarantees a proposer's Phase-1 majority sees any chosen value; the adopt-highest rule forces it to carry that value forward; together they make it impossible for two different values to be chosen, no matter how many proposers run concurrently or how the network misbehaves.

This safety argument is worth being able to reproduce from memory, because it is the template for reasoning about every consensus and replication protocol you will meet. Its three moves — a value chosen by a majority is durably remembered; any future majority overlaps that one; the overlap forces the future proposer to adopt the value — recur, with different names, in Raft's Leader Completeness proof, in Zab's correctness argument, and in the verification of any majority-based system. Learn it once here, deeply, and you have learned the shape of consensus safety everywhere.

If you take away one organizing principle, let it be that *safety comes from the acceptor rules plus the adopt-highest rule plus quorum intersection, and none of it depends on there being a single leader.* Leadership (the distinguished proposer of Multi-Paxos) is purely a *liveness* optimization — it avoids dueling-proposer livelock and, by amortizing Phase 1 across all slots, collapses steady-state cost to one round-trip. This clean separation — safety from the invariants, liveness from leadership — is the same safety/liveness split from file 01, and it is the deepest lesson Paxos teaches. Every confusing detail of the algorithm becomes clear once you ask "is this protecting safety (P2) or enabling liveness (avoiding duels, amortizing phases)?"

Above all, remember the one-sentence essence: *a chosen value lives durably in a majority, and quorum overlap forces every future proposer to find it and carry it forward.* Hold that sentence and the whole algorithm coheres.

The connections forward are direct and important. **Raft** (next) provides Paxos's exact guarantees but makes the stable leader *mandatory and central* and constrains the log to have no gaps and commit in order — trading Paxos's generality for understandability. Where Paxos says "adopt the highest accepted value per slot," Raft says "the leader forces its log onto followers"; these are two solutions to the same log-repair problem. **Coordination services** (Chubby is literally Paxos; etcd/ZooKeeper use Raft/Zab) package this consensus behind an API so you never implement it. **Distributed locks and fencing** reuse Paxos's ballot-number idea as *fencing tokens* — the same monotonic-number-fences-stale-actors mechanism seen here in the promise ratchet. And the **replicated state machine** built by running Multi-Paxos per log slot is the master application that turns "agree on one value" into "run a fault-tolerant service," closing the loop with file 01's central framing.

A final piece of advice: resist the urge to implement Paxos in production, and instead *understand it deeply* so you can use its descendants wisely. The "Paxos Made Live" experience — even Google found implementing it far harder than the paper suggested — is the definitive argument for using battle-tested libraries and coordination services. What this file gives you is not a license to write your own Paxos, but the mental model to reason about *any* consensus system: to know what "chosen" means, why quorums are majorities, why leadership is a liveness tool, and where the subtle safety-critical steps (durable state, adopt-highest, safe reconfiguration) lie. That understanding is what makes you effective with Raft, etcd, Spanner, and every consensus-backed system you will ever build on.

If there is a single sentence to carry forward, let it be this: *Paxos is safe because a chosen value lives durably in a majority, and any future proposer is forced by quorum overlap to find that value and carry it forward.* Everything else — the two phases, the ballot numbers, the leader, the reconfiguration dance — is machinery to make that one sentence true under crashes, restarts, partitions, and concurrency. Hold that sentence, and the whole algorithm coheres around it. The next file, Raft, tells the same story with a different cast and a friendlier script, but the plot — safety from quorum overlap and forced value adoption, liveness from a stable leader — is identical.

---

One last connective thought before the reference material. Paxos and Raft are often presented as rivals, but the healthier framing is that Paxos is the *theory* and Raft is one particularly-well-packaged *practice*. Learning Paxos gives you the conceptual vocabulary — chosen vs. learned, quorum intersection, adopt-highest, ballot ratchet, stable leader — in its most general form; learning Raft (next) gives you a concrete, implementable instance of those same ideas with the rough edges filed off. Neither replaces the other: Paxos makes you *understand* consensus, Raft makes you *build* it. The two files together, read in sequence, should leave you able to reason about any consensus system you encounter, because you will recognize its mechanisms as instances of the general pattern Paxos lays bare.

## 16. Notation / quick reference

Consistent notation: acceptors number `n`, majority is ⌊n/2⌋ + 1; ballot/proposal numbers are `(round, proposerID)` compared lexicographically; `promisedNum`, `acceptedNum`, `acceptedValue` are the acceptor's durable fields; a value is *chosen* when a majority accept it. This notation follows Lamport's *Paxos Made Simple* closely, so it should feel familiar when you read the paper; where this file uses `promisedNum`/`acceptedNum`, the paper uses more terse mathematical notation, but the concepts are identical.

This quick reference, together with the three-safety-pillars-plus-one-liveness-pillar summary and the two key diagrams (§6.2 adopt-highest, §6.5 Multi-Paxos fast path), constitutes a portable mental model of Paxos you can carry into any consensus discussion. If you can reconstruct the algorithm from these anchors — the notation, the pillars, the diagrams — you have internalized Paxos at the level this file set out to teach, and you are well-prepared for Raft, which retells the same story with a friendlier cast.

- **n** — number of acceptors; majority = ⌊n/2⌋ + 1, tolerates ⌊(n−1)/2⌋ failures.
- **Ballot / proposal number** — totally ordered, per-proposer unique; the logical clock.
- **promisedNum** — highest Prepare an acceptor has promised to.
- **acceptedNum / acceptedValue** — the acceptor's last accepted proposal.
- **Phase 1 (Prepare/Promise)** — reserve a number; learn accepted history.
- **Phase 2 (Accept/Accepted)** — commit a value; majority ⇒ chosen.
- **P2** — if v is chosen, every higher-numbered chosen proposal has value v.
- **Adopt-highest rule** — propose the highest-numbered accepted value seen, else your own.
- **Chosen** — accepted by a majority (a distributed fact).
- **Learned** — a node knows a value is chosen.
- **Multi-Paxos** — one Phase 1 per leadership term; one Phase 2 (round-trip) per slot.
- **The three safety pillars** — durable acceptor state, quorum intersection, adopt-highest rule.
- **The one liveness pillar** — a stable leader (distinguished proposer) to avoid dueling proposers.

Committing these pillars to memory gives you a compact, portable summary of the entire algorithm: three ingredients for safety, one for liveness. Almost any question about Paxos can be answered by identifying which pillar is relevant and reasoning from it. This is the same "safety from invariants, liveness from leadership" structure that recurs across all of Phase 4, and Paxos is where it is expressed most purely.

| Symbol / term | Meaning |
|---|---|
| n | number of acceptors |
| ⌊n/2⌋+1 | majority quorum |
| (round, proposerID) | ballot number construction |
| promisedNum | highest promised Prepare |
| acceptedNum/Value | last accepted proposal/value |
| P2 | the core safety invariant |
| chosen | accepted by a majority |
| stable leader | distinguished proposer amortizing Phase 1 |

Recall the file-01 vocabulary map: Paxos's *ballot number* is Raft's *term* and Zab's *epoch*; Paxos's *distinguished proposer* is Raft's *leader*; Paxos's Phase 1 is Raft's *election + log repair*, and Phase 2 is Raft's *AppendEntries*. Translating between these makes the next file feel like a continuation rather than a fresh start.

