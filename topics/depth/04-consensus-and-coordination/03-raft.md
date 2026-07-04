# 03 — Raft

> **Mental model:** Think of Raft as a company that insists on having exactly one CEO at a time, elected by a majority of the board, and that runs entirely by the CEO dictating a numbered list of decisions into a shared minute-book that every board member copies down verbatim. Time is divided into numbered "terms of office"; each term has at most one CEO, and a candidate can only become CEO if a majority of the board votes for them — and the board will only vote for a candidate whose minute-book is at least as up-to-date as their own. Once elected, the CEO is the *sole* author of new minutes: board members never write their own entries, they only copy the CEO's, in order, with no gaps. A minute is "official" (committed) once a majority of the board has it written down. If the CEO goes silent, the board waits a (randomly-staggered) while and then holds a new election. This one-strong-leader-per-numbered-term design, with the "your log must be up to date to win" voting rule, is what makes Raft both *understandable* and *correct* — the leader is the single source of truth, and the election rules guarantee a new leader can never erase official history.

> **A second analogy:** Imagine a relay race where the baton (leadership) may be held by only one runner at a time, and each leg of the race is stamped with an ever-increasing lap number (the term). A runner may only pick up the baton if a majority of judges agree they are currently ahead (have the most complete log); this prevents a runner who fell behind from ever grabbing the baton and running the wrong way. Once holding the baton, the runner calls out each step and every other runner mirrors it exactly, in order. A step "counts" only when a majority have mirrored it. If the baton-holder stumbles (crashes), the judges wait a randomly-different moment each before offering the baton to a new runner — the randomness ensures they rarely all offer at once, so a clean handoff usually happens fast. Raft is this disciplined relay: one baton, ever-increasing laps, up-to-date-to-lead, mirror-in-order, majority-to-count.

### Prerequisites
- **The consensus problem** — agreement/validity/termination, FLP, quorum intersection, safety vs. liveness (file 01)
- **Paxos** — proposer/acceptor roles, ballot numbers, quorum-intersection safety, stable leader (file 02); Raft is best understood as Multi-Paxos repackaged
- Logical clocks / monotonic counters (Raft's *term* is one)
- Replicated state machines and the log-as-sequence-of-decisions idea
- Message-passing over an unreliable, asynchronous network; comfort reading Go and pseudocode

### Builds toward
- **Leader election & coordination services** — etcd (Raft-based) is a coordination service; Consul, and Kafka's KRaft use Raft
- **Distributed locks & fencing** — Raft's *term* is the fencing epoch; etcd leases build on Raft
- **Replicated data stores** — CockroachDB, TiDB, YugabyteDB shard data into per-range Raft groups
- **Membership change / reconfiguration** — Raft's joint consensus
- **Snapshots & log compaction** — keeping a replicated log bounded in size
- **Linearizable reads** — lease-based and read-index techniques on top of Raft

Raft was created in 2014 by Diego Ongaro and John Ousterhout with an explicit, unusual design goal: **understandability**. Their paper is titled *In Search of an Understandable Consensus Algorithm* precisely because the field's incumbent, Paxos, was correct but so hard to understand that even expert teams struggled to implement it (recall "Paxos Made Live"). Raft provides the *same guarantees* as Multi-Paxos but decomposes the problem into three digestible sub-problems — **leader election**, **log replication**, and **safety** — and constrains the design (strong leader, no log gaps, in-order commit) to eliminate the many degrees of freedom that made Paxos hard. The result is the *de facto* default for new consensus deployments: etcd (behind Kubernetes), Consul, CockroachDB, TiDB, and many more run Raft. If you learn one consensus algorithm well enough to implement, it should be Raft — and this file aims to take you there, building on the Paxos foundations from file 02.

---

## 1. What is it?

Before the formal treatment, it helps to fix the single sentence that captures Raft: *one leader per numbered term, elected only if up-to-date, dictates an append-only log that followers copy verbatim, and an entry counts once a majority holds it.* Every subsection below elaborates one clause of that sentence. If you keep the sentence in mind as scaffolding, the details hang naturally on it rather than floating as disconnected rules. This is deliberately how Raft was designed — to be summarizable in a sentence and decomposable into a few understandable parts — which is why it succeeds where Paxos's terse minimalism intimidates.

### 1.1 Definition and scope

Because Raft is best understood as Multi-Paxos repackaged, this file assumes you have read file 02 and will repeatedly draw the correspondence. Wherever a Raft concept appears, ask "what was this called in Paxos?" — term ↔ ballot, election ↔ Phase 1, AppendEntries ↔ Phase 2, election restriction ↔ adopt-highest. This cross-referencing is not just pedagogical convenience; it reveals that the two algorithms are the *same solution* to the *same problem*, differing only in how they package it. If you find a Raft rule puzzling, translating it to its Paxos equivalent (or vice versa) often clarifies it, because the same safety necessity underlies both. The two files are meant to be read as a pair, each illuminating the other.

**Raft** is a consensus algorithm for managing a **replicated log** — the master application of consensus from file 01. A cluster of servers (typically 3 or 5) maintains identical copies of a log of commands; Raft ensures every server's log is identical and that commands are applied to each server's state machine in the same order, so all servers behave as one fault-tolerant machine. Raft tolerates the failure of a minority of servers (2 of 5, 1 of 3) and continues operating as long as a majority is up and can communicate. It provides exactly the guarantees consensus demands — agreement, validity, and (conditional, per FLP) termination — packaged as a replicated log with a strong leader.

The defining characteristic of Raft, and the source of its understandability, is the **strong leader**. At any time, a Raft cluster has at most one leader; all client requests go through the leader; the leader is the *sole* source of new log entries; and log entries flow *only* from leader to followers, never the reverse. This asymmetry is a deliberate simplification: by funneling everything through one leader and forbidding followers from originating entries, Raft eliminates the many concurrent-proposer interleavings that make Paxos hard to reason about. Where Multi-Paxos *permits* a stable leader as an optimization, Raft *requires* one and builds its entire design around it. The strong leader is not just a performance tool in Raft; it is the organizing principle that makes the whole algorithm comprehensible.

Raft decomposes consensus into three sub-problems, and this decomposition is its pedagogical masterstroke. **Leader election**: how the cluster picks a single leader and detects when the leader has failed. **Log replication**: how the leader accepts client commands, appends them to its log, and replicates them to followers. **Safety**: the invariants that guarantee a newly-elected leader always has all committed entries, so no committed entry is ever lost across leader changes. Each sub-problem can be understood largely independently, and the safety sub-problem's key rule (the "election restriction" — only a candidate with an up-to-date log can win) is the linchpin that ties them together. This file follows the same decomposition.

It is worth stating up front the relationship to Paxos, since file 02 laid the groundwork. Raft is, in essence, **Multi-Paxos with the design choices fixed and the vocabulary changed for clarity**. Raft's *term* is Paxos's *ballot number*; Raft's *leader election* is Paxos's *Phase 1* (establishing a proposer's precedence); Raft's *AppendEntries* is Paxos's *Phase 2* (replicating a value); Raft's "the leader forces its log onto followers" is Paxos's per-slot "adopt the highest accepted value" applied through a single authoritative log. Everything you learned about quorum-intersection safety, durable state, and the safety/liveness split carries over directly. Raft's contribution is not new theory but a *prescriptive, understandable packaging* of the same theory — which turns out to matter enormously for building correct systems.

One consequence of the strong-leader design worth appreciating early is how much it *simplifies the failure reasoning*. In Paxos, you must reason about arbitrarily many concurrent proposers and their interleaved phases; in Raft, at any instant there is at most one leader authoring entries, so the "who can write what" question has a single answer per term. This collapse of the state space is the whole point: by forbidding the concurrency that Paxos permits (multiple proposers) and the structural freedom Paxos allows (log gaps, out-of-order commit), Raft shrinks the number of cases an implementer or reader must consider from "many and interleaved" to "few and sequential." Understandability is not achieved by hiding complexity but by *removing degrees of freedom* — and the strong leader is the biggest degree of freedom Raft removes.

### 1.2 Terms — Raft's logical clock

Of the three sub-problems, *safety* is the one that ties the other two together and is easiest to overlook. Leader election and log replication are the visible, mechanical parts; safety is the set of invariants ensuring those mechanics never lose committed data across leader changes. A novice might implement election and replication and have a system that "works" in testing, yet violates safety under a specific crash-and-reelection interleaving — because the safety invariants (especially the election restriction and the previous-term commit rule) are subtle and their necessity only appears under adversarial timing. This is why this file, like the Raft paper, treats safety as a first-class sub-problem deserving careful, separate attention, rather than an emergent property of "just do election and replication correctly." Getting the visible parts right is necessary but not sufficient; the invisible safety invariants are what make the difference between a demo and a correct system.

**Terms** are Raft's logical clock, and understanding them is the key to understanding Raft. Time in a Raft cluster is divided into consecutive, numbered **terms**, each beginning with an election. A term is a period during which *at most one* leader holds office. If an election produces a leader, that leader serves for the rest of the term; if an election is split (no majority), the term ends with no leader and a new term (with a new election) begins. Terms are monotonically increasing integers, and every server stores the *current term* it knows about (`currentTerm`), persisted to stable storage.

Terms serve two critical functions. First, they *order* events: a message from an older term is stale and can be rejected, while seeing a *newer* term tells a server it has fallen behind. Second, they *fence stale leaders*: if a leader from term 3 is partitioned away and a new leader is elected in term 4, the term-3 leader's messages carry the old term and are rejected by any server that has advanced to term 4. This is exactly the epoch/fencing mechanism from files 01 and 02 — the term *is* Raft's fencing epoch, and it is the single most important safety device in the algorithm. The rule "whenever a server sees a term greater than its own, it updates its term and reverts to follower" is the universal term-comparison logic that keeps the cluster consistent about who leads.

Terms also embody the FLP-escape logic. Elections are triggered by *timeouts* (partial synchrony): a follower that hears nothing from a leader for an *election timeout* concludes the leader may have failed and starts a new term by becoming a candidate. Because timeouts can fire spuriously (a slow network wrongly suspected as a dead leader), elections can happen unnecessarily, harming liveness temporarily — but they never harm safety, because the term/fencing mechanism ensures at most one leader per term can act authoritatively. This is the file-01 pattern exactly: timeouts drive liveness (triggering elections), quorums and terms guarantee safety (one leader per term, majority to win).

A helpful way to think about terms is as *chapters in the cluster's history*, each chapter having at most one author (leader). When you read a log entry, its term tells you which chapter — which leadership regime — created it, and comparing terms tells you which regime is more recent. The monotonic increase of terms means history only moves forward: a new chapter can never be numbered lower than an old one, so "which is newer" is always unambiguous. This chapter metaphor also clarifies why a term can end *without* a leader (a split vote closes a chapter with no author and opens the next) and why every server must durably remember the highest chapter it has seen (so a restart doesn't cause it to re-participate in an old chapter). Terms are the spine of Raft's timeline, and almost every safety check is ultimately a term comparison.

### 1.3 Server states: follower, candidate, leader

Every Raft server is in one of three states at any time: **follower**, **candidate**, or **leader**. The state machine of transitions is small and is worth memorizing.

It is worth appreciating that these three states, and the transitions between them, are *all* triggered by comparisons involving terms and by timeouts — there is no other kind of trigger. This uniformity is deliberate: by making every transition a consequence of either "a timer fired" or "I saw a term that changes my situation," Raft avoids the profusion of special cases a richer state model would introduce. A reader or implementer needs to reason about only these two kinds of events, and for each the response is well-defined in every state. This is understandability achieved through *regularity* — the same small set of triggers governs the entire lifecycle.

A **follower** is passive: it responds to RPCs from leaders and candidates but never initiates. It applies committed entries the leader tells it about. If it receives no communication (heartbeat or AppendEntries) from a leader within its randomized election timeout, it suspects the leader has failed and becomes a candidate. Followers are the default and most common state; in a healthy cluster of 5, there is 1 leader and 4 followers.

A **candidate** is a server trying to become leader. It transitions from follower when its election timeout fires. On becoming a candidate, it increments `currentTerm`, votes for itself, and sends `RequestVote` RPCs to all other servers. Three outcomes are possible: (1) it receives votes from a majority and becomes *leader*; (2) it receives an AppendEntries from a legitimate leader (with term ≥ its own), recognizes that leader, and reverts to *follower*; or (3) the election times out with no winner (a split vote), and it starts a new election with a higher term. The candidate state is transient — a server is a candidate only during an election.

A **leader** is the sole authority. On winning an election, a server becomes leader and immediately begins sending periodic *heartbeats* (empty AppendEntries) to all followers to assert its authority and prevent new elections. It accepts client commands, appends them to its log, replicates them via AppendEntries, and advances the commit index once entries are on a majority. A leader remains leader until it crashes, is partitioned, or discovers a server with a higher term (at which point it reverts to follower). Crucially, there can be at most one leader per term, guaranteed by the majority-vote requirement and the one-vote-per-server-per-term rule.

The transitions between these states are triggered by exactly three events: *timeouts* (follower→candidate, candidate→candidate on split), *winning an election* (candidate→leader), and *discovering a higher term or a legitimate leader* (any→follower). This small, well-defined state machine is a large part of why Raft is understandable — there are only three states and a handful of transitions, versus Paxos's more fluid role model. You can hold the entire control flow of Raft in your head.

A frequently-asked question about the three states is "why have a separate candidate state at all — why not go directly from follower to leader?" The candidate state exists because becoming leader is not instantaneous or unilateral: it requires *soliciting and collecting* a majority of votes, which takes time and may fail (split vote) or be preempted (another leader emerges). The candidate state is precisely the "campaigning" period during which the server has left follower-hood but not yet secured leadership. Modeling it explicitly makes the algorithm's behavior during elections well-defined — a candidate has clear rules for what to do when it receives votes, when it sees a legitimate leader, and when it times out — rather than leaving the "becoming leader" transition as a fuzzy, underspecified moment. The explicit candidate state is another instance of Raft removing ambiguity by naming and specifying every situation.

### 1.4 Leader election in detail

**Leader election** is triggered when a follower's **election timeout** elapses without hearing from a leader. The follower increments `currentTerm`, transitions to candidate, votes for itself, persists its vote, and sends `RequestVote(term, candidateId, lastLogIndex, lastLogTerm)` to all peers. Each peer grants its vote if and only if: (a) the candidate's term is ≥ the peer's current term, (b) the peer has not already voted for someone else in this term (each server votes at most once per term), and (c) the candidate's log is *at least as up-to-date* as the peer's — the crucial **election restriction** examined in §1.6. A candidate that collects votes from a majority (including its own) becomes leader.

The **randomized election timeout** is Raft's elegant solution to the split-vote / dueling-candidates problem (the analog of Paxos's dueling proposers). Each server picks its election timeout randomly from a range (e.g., 150–300 ms). Because the timeouts are randomized, it is unlikely that two followers time out at the exact same moment; usually one times out first, becomes a candidate, and wins the election before any other follower times out. If a split vote *does* occur (two candidates each get some votes but neither a majority), each candidate times out again after another *random* interval, and the randomness makes a repeated tie unlikely — so elections converge quickly. This randomization is precisely the file-01 escape route "randomization breaks symmetry," applied to leader election, and it is why Raft elections are fast and rarely livelock.

Heartbeats are the mechanism that *prevents* unnecessary elections. Once elected, the leader sends periodic empty AppendEntries (heartbeats) at an interval shorter than the election timeout. Each heartbeat resets followers' election timers, so as long as the leader is alive and reachable, no follower's timeout fires and no election occurs. The relationship between the heartbeat interval and the election timeout is a key tuning parameter: the heartbeat interval must be comfortably shorter than the election timeout (so heartbeats reliably arrive before timeouts fire), and the election timeout must be comfortably longer than typical network round-trip time (so transient delays don't trigger spurious elections). This is the same "timeouts must exceed real delays" discipline from file 01's failure detectors.

A common question at this point is "how does the very first leader get elected, when no one has heard from a leader yet?" The answer: at startup, all servers are followers with randomized election timers. The first server whose timer fires becomes a candidate, requests votes, and — since all logs are empty (equally up-to-date) and no one has voted yet — wins easily. The randomization ensures the timers don't all fire at once, so bootstrap elections are as clean as steady-state ones. There is nothing special about the first election; it is the same mechanism, and the empty-log symmetry actually makes it *easier* (any candidate is up-to-date). This uniformity — the same election mechanism handles bootstrap, failover, and split-vote recovery — is another instance of Raft removing special cases, which aids both understanding and correctness.

Another point about elections: a candidate that fails to win (split vote) does not lose any progress or safety — it simply increments its term and tries again after a new random timeout. Terms are cheap and plentiful (a 64-bit counter), so burning through several during a contested election is harmless. This mirrors Paxos's ballot numbers being a plentiful coordination device rather than a scarce resource. The willingness to "waste" terms on failed elections is part of why Raft can afford cheap, frequent elections — there is no cost to a failed election beyond a brief delay, so the algorithm errs toward electing promptly whenever a leader is suspected, confident that even a few failed attempts will quickly resolve to a single leader.

### 1.5 Log replication in detail

The heartbeat mechanism embodies a subtle but important design decision: leadership is *asserted continuously*, not established once. A leader does not win an election and then rest on that authority; it must keep proving it is alive and reachable by sending heartbeats faster than followers' election timers. The moment it stops (crash, partition, or even just being too slow), followers time out and elect a replacement. This "continuous re-assertion" of leadership is what makes failover automatic and prompt — there is no separate "is the leader dead?" detector; the *absence of heartbeats* is the detector, built directly into the replication mechanism. It is an elegant unification: the same AppendEntries RPC that replicates entries also serves as the liveness signal, so a leader that can replicate is by definition alive, and a leader that cannot is automatically replaced. Failure detection and leadership assertion are the same mechanism.

Once a leader is established, **log replication** is the steady-state operation. A client sends a command to the leader; the leader appends it as a new entry to its log (each entry stores the command and the term in which it was created), then sends `AppendEntries(term, leaderId, prevLogIndex, prevLogTerm, entries[], leaderCommit)` to all followers in parallel. When a follower receives AppendEntries, it performs the **consistency check**: it accepts the new entries only if its log contains an entry at `prevLogIndex` with term `prevLogTerm`. If the check passes, the follower appends the entries (truncating any conflicting suffix first) and replies success; if it fails (the follower's log doesn't match at that point), it replies failure, and the leader retries with a lower `prevLogIndex` to find the point where the logs agree.

The consistency check enforces the **Log Matching Property**, one of Raft's key invariants: *if two logs contain an entry with the same index and term, then the logs are identical in all entries up through that index.* This powerful property means that a single matching (index, term) pair guarantees the entire prefix matches — so the leader can bring a follower's log into agreement by finding the last matching point and overwriting everything after it with the leader's entries. The property holds by induction: the leader creates at most one entry per index per term, and the consistency check ensures a follower only accepts an entry if the preceding entry matches, so agreement propagates.

An entry is **committed** once the leader that created it has replicated it to a *majority* of servers — at which point it is durable and will never be lost (guaranteed by the safety invariants). The leader tracks a `commitIndex` (the highest committed entry) and includes it in AppendEntries (`leaderCommit`), so followers learn which entries are committed and can apply them to their state machines. Once an entry is committed, the leader applies it to its own state machine and returns the result to the client. Committed entries are applied *in log order* on every server, which — because the logs are identical (Log Matching) and the state machines are deterministic — guarantees every server reaches identical state. This is the replicated-state-machine payoff.

There is a subtle and important rule about *when* the leader may advance the commit index, examined fully in §1.7: a leader may only directly commit entries *from its own current term*. Entries from previous terms are committed *indirectly*, once a current-term entry above them is committed. This "can't commit previous-term entries by counting replicas alone" rule is one of Raft's most subtle points and a place where naive implementations introduce a genuine safety bug. We defer the full explanation to §1.7 because it requires the safety invariants as context.

A point worth dwelling on is the *direction of information flow*. In Raft, log entries flow strictly one way: leader → follower, never follower → leader. Followers never originate entries and never push their entries to the leader; they only accept what the leader sends. This one-directional flow is another degree of freedom Raft removes relative to Paxos (where any proposer can originate values), and it is what makes the leader unambiguously *the* source of truth. When a follower's log diverges from the leader's, the resolution is always "the follower conforms to the leader," never negotiation — because the leader, by the election restriction, is guaranteed to have all committed entries, so its log is safe to impose. This asymmetric, one-directional flow is central to Raft's simplicity: there is always a single authoritative log (the leader's), and disagreement is always resolved in its favor.

### 1.6 The election restriction — Raft's safety linchpin

The next three subsections (§1.6–1.7 plus the properties in §1.10) are the *safety* sub-problem, and they are where Raft's subtlety concentrates. If §1.2–1.5 (terms, states, election, replication) are the visible mechanics you could reconstruct from intuition, §1.6–1.7 are the invariants whose necessity is genuinely non-obvious — the election restriction and the previous-term commit rule. These are the parts that, gotten wrong, produce silent data loss under specific interleavings, and they are the parts that distinguish a *correct* Raft from a merely *working-in-testing* one. Read them slowly, and return to them after the diagrams in §6.4 and the worked trace in §7b, which make their necessity concrete.

The single most important safety rule in Raft is the **election restriction**: *a candidate can only win an election if its log is at least as up-to-date as a majority of the cluster's logs.* Concretely, when a server receives a `RequestVote`, it refuses to vote for the candidate if the voter's own log is "more up-to-date" than the candidate's, where "up-to-date" is defined by comparing the (term, index) of the last log entries: the log with the later last-entry term is more up-to-date; if the terms are equal, the longer log (higher last index) is more up-to-date.

Why does this matter so much? It is the mechanism that guarantees the **Leader Completeness Property**: *a leader for a given term contains all entries committed in previous terms.* Here is the reasoning. A committed entry is, by definition, on a majority of servers. For a candidate to win, it needs votes from a majority. Any two majorities intersect (quorum intersection!), so the candidate's voting majority must include at least one server that holds the committed entry. But that server will *only vote* for the candidate if the candidate's log is at least as up-to-date as its own — which, since it holds the committed entry, requires the candidate to *also* hold that entry (or a later one that supersedes it). Therefore any candidate that can win an election necessarily has all committed entries. This is the Raft analog of Paxos's adopt-highest rule, achieved not by copying values from acceptors but by *refusing to elect a leader that lacks committed history*.

This is a beautiful and subtle inversion of the Paxos approach. Paxos lets any proposer run, but forces it to *learn and adopt* existing values in Phase 1. Raft instead *prevents* a would-be leader from winning at all unless it already has the committed history. Both achieve the same end — a new leader never contradicts committed decisions — but Raft's approach is arguably more understandable because it front-loads the safety check into the *election* rather than into a value-selection step. The election restriction is where Raft's safety lives, and understanding *why quorum intersection makes it work* (a winning majority overlaps the committing majority, and the up-to-date rule forces the overlap voter to have compelled the candidate to hold the entry) is understanding the heart of Raft.

It is worth appreciating how the election restriction and the Log Matching Property work *together* to make log repair safe. Log Matching guarantees that if two logs agree at one (index, term) point, they agree on the entire prefix — so aligning at one point aligns everything before it. The election restriction guarantees the leader has all committed entries — so imposing the leader's log on a follower never destroys a committed entry (any entry the leader lacks was necessarily uncommitted). Combine them: when a leader repairs a follower's divergent log by finding the last agreement point and overwriting the suffix, it can only be overwriting *uncommitted* entries (committed ones are on the leader too, by Leader Completeness, so they'd be in the agreeing prefix), and the overwrite brings the follower into exact agreement (by Log Matching). This is why "the leader forces its log onto followers" is safe — the two properties jointly guarantee it never destroys committed data and always achieves agreement.

This interplay is a good example of how Raft's properties are not independent but *mutually reinforcing*, forming a tight logical structure. You cannot fully understand any one property in isolation; their power comes from how they combine. Log Matching without Leader Completeness would let a leader lacking committed entries impose a wrong log; Leader Completeness without Log Matching would guarantee the leader has committed entries but not that imposing its log aligns followers correctly. Together, they make the simple operation "overwrite the follower's divergent suffix with the leader's" both safe and correct. Recognizing these interlocking dependencies — rather than memorizing the properties as a flat list — is what it means to truly understand Raft's safety argument.

### 1.7 Why a leader cannot directly commit previous-term entries

Brace yourself: the following subsection is the single hardest idea in Raft, and it is genuinely subtle enough that it eluded careful readers of early consensus descriptions and remains a favorite interview question and a common implementation bug. Read it slowly, and do not be discouraged if it takes several passes — the diagram in §6.4 and the worked trace in §7b are designed to make it concrete, and returning to this subsection after them will make it click. The reward for understanding it is genuine: you will grasp the precise definition of "committed" and why it is subtler than "on a majority."

This is the subtlest point in all of Raft, and getting it wrong introduces a real safety bug, so it deserves careful treatment. The naive rule "an entry is committed once it is on a majority" is *almost* right but dangerously wrong for entries from *previous* terms. Raft's actual rule is: **a leader may only mark an entry committed by counting replicas if that entry is from the leader's own current term; entries from earlier terms become committed only indirectly, when a later entry from the current term is committed above them.**

To see why, consider the classic scenario from the Raft paper (a version of which appears in §7b). Suppose leader S1 in term 2 replicates an entry at index 2 to a minority, then crashes. Later S5 becomes leader in term 3 (it could win because its log was up-to-date enough among the servers that voted). S5 then crashes, and S1 comes back as leader in term 4. S1 sees its old term-2 entry at index 2 is now on a majority (because it re-replicated it) and — under the naive rule — marks it committed. But then S1 crashes, and S5 becomes leader again (in a higher term); S5's log did *not* have the term-2 entry, and because the term-2 entry was only ever "committed" by replica-counting (not protected by a current-term entry above it), S5 can legitimately overwrite index 2 with its own entry. A committed entry has been lost — a safety violation.

The fix is exactly Raft's rule: S1 in term 4 must *not* mark the term-2 entry committed merely because it is on a majority. Instead, S1 appends a *new* entry from term 4 and replicates it; once that term-4 entry is committed (on a majority), the term-2 entry beneath it is committed *indirectly* and safely, because now the Log Matching Property and the election restriction protect it — any future leader must have the term-4 entry (and thus the term-2 entry beneath it) to win. The intuition: replica-counting alone is insufficient for old-term entries because a future leader might not have them and could overwrite them; only by "anchoring" them beneath a current-term committed entry does the election restriction guarantee their survival. A common way Raft implementations enforce this in practice is by having a new leader immediately append a **no-op entry** in its term, which, once committed, indirectly commits everything before it. This subtle rule is a frequent source of bugs and a favorite interview question precisely because it is non-obvious.

A practical footnote on the no-op-on-election technique, since it is a place where the paper's core and real implementations diverge slightly. The original Raft paper's core does not mandate a no-op; it simply requires that a leader not directly commit previous-term entries. But because that means leftover previous-term entries stay uncommitted until a new client command arrives — which could be a while on a quiet cluster, delaying the completion of the previous leader's work — most implementations add the no-op as a pragmatic accelerator. The no-op is a *current-term* entry, so committing it (once on a majority) indirectly commits everything before it, promptly finishing the previous regime's business. This is a good example of the gap between "the algorithm as proved" and "the algorithm as deployed": the no-op is not required for *safety* (the core rule already ensures that) but is near-universal for *promptness*. Recognizing which additions are safety-required versus performance-motivated is a recurring skill when reading real Raft code against the paper.

### 1.8 Membership changes (joint consensus)

Changing the set of servers in a Raft cluster — adding a node, removing a failed one — is **reconfiguration**, and like in Paxos it is safety-critical because the definition of "majority" changes. The hazard is identical to Paxos's: if servers switch from the old configuration to the new one at different times, there can be a moment where two disjoint majorities (one under the old config, one under the new) each elect a different leader — split-brain via reconfiguration.

Raft's solution is **joint consensus**: an intermediate configuration `C_old,new` that requires majorities of *both* the old and new configurations for elections and commitment. The transition goes: the leader first commits `C_old,new` (which requires a majority of old *and* a majority of new, so no decision can be made without overlap), then commits the final `C_new`. During the joint phase, no decision can be made by either configuration alone — both must agree — which eliminates the disjoint-majority hazard. This two-phase approach ensures safety across the transition, though it is intricate enough that the Raft authors later proposed a simpler *single-server change* approach (add or remove one server at a time), which avoids the overlap hazard because a single-server change cannot create two disjoint majorities. Most production implementations use single-server changes for their simplicity. As with Paxos, reconfiguration is a place where naive implementations most often introduce subtle bugs, and it is a strong argument for using a mature library.

A production Raft must also handle *client interaction* carefully, which the core algorithm underspecifies. Two problems arise. First, **duplicate requests**: because a client may retry after a lost acknowledgment (at-least-once delivery), the same command could be committed twice. Raft implementations solve this by having each client tag requests with a unique serial number and having the state machine track the highest applied serial per client, so a retried command is recognized and not re-applied — turning at-least-once into effectively-once. Second, **linearizable reads**: as §5.10 covers, a read must reflect all prior committed writes, which requires confirming current leadership (read-index or lease) rather than naively reading a possibly-stale leader. Together, deduplication and linearizable reads are what make a Raft-backed service behave as a single, correct, linearizable machine from the client's perspective — and both are common gaps in naive implementations. Client interaction is the "last mile" of turning Raft into a usable service, and it is why real Raft deployments include machinery well beyond the election-and-replication core.

### 1.9 Snapshots and log compaction

A replicated log grows without bound as commands accumulate, which is impractical — servers cannot store an infinite log, and a newly-added or long-lagging server cannot replay the entire history efficiently. **Log compaction via snapshots** solves this: periodically, each server takes a *snapshot* of its current state-machine state and discards all log entries up to that point. The snapshot captures the effect of all those entries in compact form (the actual key-value state, say, rather than the sequence of writes that produced it), plus the index and term of the last included entry (needed to preserve the Log Matching consistency check).

Snapshots introduce a new RPC, `InstallSnapshot`, for the case where a follower has fallen so far behind that the leader has already discarded the log entries the follower needs. Rather than replaying entries the leader no longer has, the leader sends its snapshot directly, and the follower installs it wholesale, replacing its state. Snapshotting is mostly an engineering concern rather than a safety one — it does not change the core algorithm's correctness — but it is essential for any practical deployment, and it interacts subtly with membership changes and the consistency check (the snapshot's last-included-index/term must be tracked to keep the log matching invariant intact). This is another item on the long list of "things a real Raft needs beyond the core algorithm," reinforcing the theme that even understandable Raft requires substantial engineering to deploy.

### 1.10 The five safety properties

Raft's correctness is captured by five properties that the algorithm guarantees at all times. Memorizing these — and understanding which mechanism enforces each — is the best way to hold Raft's correctness in your head.

**Election Safety:** At most one leader can be elected in a given term. *Enforced by:* each server votes at most once per term, and a majority is required to win, so two candidates cannot both get a majority in the same term (their majorities would overlap on a server that voted only once).

**Leader Append-Only:** A leader never overwrites or deletes entries in its own log; it only appends. *Enforced by:* the leader's log is authoritative by construction; only followers ever truncate (to match the leader).

**Log Matching:** If two logs contain an entry with the same index and term, then the logs are identical in all preceding entries. *Enforced by:* the leader creates at most one entry per index per term, and the AppendEntries consistency check ensures a follower accepts an entry only if the preceding entry matches.

**Leader Completeness:** If an entry is committed in a term, it is present in the logs of all leaders of higher terms. *Enforced by:* the election restriction — a candidate must be at least as up-to-date as a voting majority, which (by quorum intersection with the committing majority) forces it to hold all committed entries.

**State Machine Safety:** If a server has applied an entry at a given index to its state machine, no other server will ever apply a different entry for that index. *Enforced by:* the combination of the above — identical logs (Log Matching) plus committed entries surviving leader changes (Leader Completeness) plus in-order deterministic application means every server applies the same command at each index.

These five properties are not independent axioms but a *layered structure*: Election Safety and Leader Append-Only are basic; Log Matching builds on the consistency check; Leader Completeness builds on Log Matching plus the election restriction; and State Machine Safety is the top-level guarantee that follows from all the others. State Machine Safety is what clients ultimately care about — it is the formal statement of "the replicated state machine behaves as one consistent machine." Tracing how the lower properties combine to yield it is the essence of Raft's correctness argument, and it mirrors exactly how Paxos's P2 was built from acceptor rules plus quorum intersection.

---

## 2. Why does it matter?

Raft's importance operates on two levels that are worth separating. At the *practical* level, Raft is the coordination substrate of an enormous swath of modern infrastructure — if you touch Kubernetes, distributed SQL, or modern service discovery, you are relying on Raft. At the *conceptual* level, Raft demonstrated that *understandability is itself an engineering property worth optimizing for* — a claim that reshaped how the field thinks about protocol design. The subsections below develop both levels, but keep the meta-point in view: Raft's greatest contribution may be proving that a "merely more understandable" algorithm, with no new theoretical power, can be transformatively valuable, because understandability directly reduces the implementation bugs that plague consensus.

### 2.1 Understandability is a first-class engineering property

Raft matters most for a reason that sounds soft but is profoundly practical: it is *understandable*, and understandability is a first-class property of a consensus algorithm because consensus is where subtle bugs cause catastrophic, silent data loss. Paxos is correct, but its difficulty meant that implementations routinely shipped bugs, took far longer than expected to build, and were hard to verify — the "Paxos Made Live" experience. Raft's authors made the radical argument that an algorithm's *understandability* directly determines the *correctness of its implementations*, and therefore optimized for it. The market agreed: Raft rapidly became the default for new systems precisely because teams could implement, test, and reason about it with far higher confidence. In consensus, an understandable algorithm is a *safer* algorithm, because the humans implementing it make fewer mistakes.

The claim that "understandability is a first-class engineering property" deserves defense, because it initially sounds like a soft preference rather than a hard engineering criterion. The rigorous argument is this: consensus bugs are *silent* (they corrupt or lose data without crashing) and *catastrophic* (a lost committed write or a split-brain can be unrecoverable). The probability of such a bug is a function of implementation complexity and the implementer's ability to reason about all cases. Therefore, an algorithm that is *easier to reason about completely* will, statistically, have *fewer such bugs* in its implementations — a direct, measurable improvement in system reliability. Understandability is not aesthetic; it is a lever on the bug rate of the most safety-critical code in a distributed system. Ongaro and Ousterhout even ran a *user study* comparing students' comprehension of Raft versus Paxos, treating understandability as an empirically-measurable property — an unusual and telling methodological choice that underscores their thesis.

### 2.2 It powers the cloud-native ecosystem

Raft matters concretely because it is the coordination substrate of the modern cloud-native stack. **etcd**, the strongly-consistent key-value store that holds all of Kubernetes' cluster state, is Raft-based — every pod scheduled, every config map, every secret in a Kubernetes cluster is stored in a Raft-replicated log. **Consul** (service discovery, config) uses Raft. **CockroachDB**, **TiDB**, and **YugabyteDB** shard their data into thousands of per-range Raft groups. **Kafka**'s newer **KRaft** mode replaces its ZooKeeper dependency with a Raft-based metadata log. When you deploy to Kubernetes, run a distributed SQL database, or use modern service mesh, you are almost certainly standing on Raft. Its correctness underwrites the reliability of a huge and growing fraction of production infrastructure.

The cloud-native adoption story also illustrates a *composition* pattern worth noting. Kubernetes does not implement consensus itself; it *depends on* etcd, which does. This layering — the application delegates all its hard coordination to a consensus-backed store — is the dominant pattern in modern infrastructure, and it is exactly what the next file (coordination services) is about. Kubernetes gets safe leader election (of its controllers), consistent configuration, and reliable cluster state *for free* by routing them through etcd, without any Kubernetes engineer implementing Raft. This is the file-01 factoring taken to its conclusion: consensus is solved once (in etcd/Raft) and consumed everywhere (by Kubernetes and countless other systems). Raft's role in the ecosystem is largely as the *engine inside* the coordination services that applications actually consume, which is why understanding it illuminates the whole stack even for engineers who only ever call etcd's API.

### 2.3 It is the teachable consensus algorithm

Raft matters pedagogically because it is *the* consensus algorithm you can actually learn to implement. Its decomposition into election, replication, and safety, its small three-state machine, and its prescriptive design make it feasible for a competent engineer to implement a working (if not production-hardened) Raft from the paper — something that is famously not true of Paxos. This teachability has a compounding benefit: because so many people understand Raft, there is a rich ecosystem of implementations, test suites (like the MIT 6.824 labs), formal specifications (TLA+), and shared operational wisdom. Choosing Raft means joining a large community that has collectively stress-tested the design and its implementations, which is itself a strong reliability argument. The teachability is not just nice for learners; it creates a virtuous cycle of scrutiny and shared knowledge that makes Raft-based systems more trustworthy.

The teachability point has a subtle downstream benefit worth naming: because so many engineers have *implemented* Raft (not just read about it), the community's collective understanding of *how consensus implementations fail* is unusually deep and well-documented. Every 6.824 student who chases down a "committed entry lost" bug, every production team that debugs an election storm, every Jepsen report that reproduces a stale read — all feed a shared body of knowledge about Raft's failure modes and their fixes. This is a network effect on *correctness knowledge*: the more people implement and operate an algorithm, the better understood its pitfalls become, and the safer the ecosystem's implementations get over time. Paxos, being harder to implement, never accumulated this breadth of hands-on failure knowledge. Raft's teachability thus improves not just individual understanding but the *collective* reliability of consensus systems.

### 2.4 It makes the safety/liveness split concrete and tunable

Raft matters because it exposes the safety/liveness tradeoff (from file 01) in a concrete, tunable form. Safety is unconditional — the five properties hold no matter the timing. Liveness depends on the *election timeout* and *heartbeat interval*, which operators tune: shorter timeouts detect failures faster (better liveness under real failures) but risk spurious elections (worse liveness under transient delays); longer timeouts are more stable but slower to recover. This tuning knob makes the abstract "liveness under partial synchrony" tangible — you literally set the timeout that determines how synchronous your system assumes the network to be. Raft thus teaches, hands-on, that liveness is a function of your timing assumptions, and that choosing those assumptions well is an operational skill, while safety is never on the table regardless.

---

### 2.5 It standardized consensus vocabulary and tooling

Raft matters because it gave the industry a *shared, standard vocabulary and toolset* for consensus. Before Raft, discussions of consensus were fragmented across Paxos variants, Viewstamped Replication, and Zab, each with its own terminology. Raft's clear terms — term, leader, follower, candidate, AppendEntries, election restriction — became a lingua franca, and its reference implementations (etcd/raft, HashiCorp raft) became reusable libraries that dozens of systems embed. This standardization has compounding value: engineers can move between Raft-based systems and immediately understand them; libraries are shared and hardened across many users; and operational knowledge (how to tune timeouts, size clusters, diagnose election storms) transfers directly. A standard, teachable algorithm with shared tooling is worth more to the industry than a marginally-more-optimal but idiosyncratic one — network effects apply to algorithms too.

### 2.6 It makes correct consensus accessible

Perhaps Raft's deepest impact is *democratizing* correct consensus. Before Raft, implementing consensus correctly was the province of a small number of experts (and even they, per "Paxos Made Live," struggled). Raft lowered the barrier enough that a competent engineer, following the paper, can build a working Raft — and that many *have*, through courses like MIT 6.824. This accessibility matters because it means consensus is no longer a mysterious black art but a teachable, learnable skill, which in turn means more systems get their coordination *right* rather than shipping buggy home-grown protocols. The proliferation of strongly-consistent systems after 2014 is in no small part due to Raft making correct consensus reachable by ordinary teams. Democratizing a critical, error-prone technique is a profound contribution, even if it added no new theoretical power.

## 3. What happens without it?

Since Raft solves the same problem as Paxos, "what happens without it" means two related things: what happens without Raft *specifically* (you fall back to Paxos's difficulty or a buggy home-grown protocol), and what happens without the *guarantees consensus provides* (the split-brain and data-loss catastrophes of file 01). The subsections below cover both, plus Raft's own liveness gap and the cost of its strong-leader design. The throughline is that Raft's rules are not arbitrary — each prevents a specific, catastrophic failure — and that Raft's contribution was making those rules *understandable enough to implement correctly*, which is the difference between a protocol that is theoretically safe and a deployed system that is actually safe.

### 3.1 You are back to Paxos's difficulty, or worse

It is worth being concrete about what "buggy home-grown protocol" means, because engineers rarely set out to build a broken consensus protocol — they build something that seems reasonable and only later discover it was consensus in disguise, done wrong. A typical example: "we'll have services register in a database, and whoever holds the 'leader' row is leader, with a timeout to take over if the holder stops updating." This *looks* like a simple coordination mechanism, but it is an incorrect consensus implementation — under a partition or a GC pause, two services can each believe they hold the leader row (or take it over), producing split-brain. Raft's value here is providing a *known-correct alternative* so you never have to discover, in production, that your reasonable-seeming scheme had a subtle consensus bug. The lesson from file 01 — "recognize the hidden consensus and route it through a proven algorithm" — applies directly: Raft (via etcd) is the proven algorithm to route that leader-election-in-disguise through.

### 3.1 You are back to Paxos's difficulty, or worse

Without Raft, your realistic options for a replicated log are Paxos (hard to implement correctly, per file 02) or a home-grown protocol (almost certainly buggy, per file 01). Raft's existence means you no longer face the false choice between "wrestle with Paxos" and "roll your own and hope." The specific thing that "happens without" Raft is that the barrier to *correctly* implementing consensus rises sharply — you either need Paxos-level expertise and testing rigor, or you accept the high risk of a bespoke protocol's silent failures. Raft lowered this barrier enough that correct consensus became accessible to ordinary competent teams, which is a large part of why strongly-consistent systems proliferated after 2014.

The barrier-lowering that Raft achieved has a subtle but important consequence: it changed *who* can build strongly-consistent systems. Before Raft, correct consensus was effectively gated behind Paxos expertise, concentrating strongly-consistent-system-building in a small number of expert teams (often at large tech companies). Raft democratized it — startups, individual engineers, and ordinary teams could now build or confidently deploy consensus-backed systems. The explosion of strongly-consistent databases, coordination services, and cloud-native infrastructure after 2014 is in significant part a consequence of this democratization. When you make a critical, error-prone capability accessible to many more people, you get both more systems built *and* (because of the shared learning and tooling that follows) systems built *more correctly* over time. This is Raft's quiet revolution: not a new capability, but a dramatic widening of who can wield an existing one safely.

### 3.2 The specific failures Raft's rules prevent

Each of Raft's rules prevents a concrete failure, and enumerating them shows the rules are not arbitrary. *Without the election restriction*, a candidate lacking committed entries could win and then overwrite committed history — losing acknowledged data (a Leader Completeness violation). *Without the term/fencing mechanism*, a partitioned old leader could keep acting authoritatively alongside a new leader — split-brain. *Without the previous-term commit rule* (§1.7), a leader could mark an old-term entry committed by replica-count and later see it overwritten — losing a "committed" entry. *Without the AppendEntries consistency check*, follower logs could diverge from the leader's undetected — breaking Log Matching. *Without persisting currentTerm/votedFor/log before replying*, a restarted server could vote twice in a term or forget committed entries — breaking Election Safety or losing data. Each rule closes a specific, real hole, exactly as Paxos's rules did.

The leaderless-period cost also motivates a real optimization used in production: *pre-vote* and *leadership transfer*. Pre-vote has a would-be candidate first check whether it *could* win (whether peers would vote for it) *before* incrementing its term and disrupting the current leader — this prevents a partitioned-then-rejoined server from forcing an unnecessary election with its inflated term. Leadership transfer lets a leader gracefully hand off to a chosen follower (for maintenance or load balancing) by telling it to start an election immediately, avoiding the timeout-based gap. Both are extensions beyond the core algorithm that reduce the frequency and cost of leaderless periods, and both illustrate that production Raft accumulates practical refinements around the understandable core. Understanding the core makes these extensions easy to grasp — they are targeted optimizations of the election mechanism you already know, not new concepts.

### 3.3 Raft's own liveness gap

Raft does not escape FLP, so it has a liveness failure mode: **repeated split elections**. If multiple followers time out simultaneously and become candidates, they may split the vote so no one gets a majority; the term ends leaderless, new elections start, and — if the randomization is insufficient or timeouts are misconfigured — this can repeat, leaving the cluster leaderless and unable to make progress. This is Raft's version of Paxos's dueling proposers, and it is prevented by the *randomized* election timeouts: because each server waits a different random interval before starting the next election, repeated exact-simultaneous timeouts become vanishingly unlikely, so one candidate soon gets ahead and wins. As with Paxos, this is a liveness issue (the cluster stalls) not a safety one (no wrong leader acts), and its cure is randomization — the file-01 escape route applied directly. Misconfigured timeouts (too short, or too little jitter) are the usual cause of election-storm incidents in practice.

The election-storm failure mode is worth one more note because it is the failure most operators actually encounter. It is a *liveness* failure — the cluster is safe throughout (no wrong leader acts, no data lost) but *stuck* (no leader means no progress). The insidious thing is that it is often triggered not by the obvious cause (a dead leader) but by *subtle timing*: a slow disk delaying the leader's heartbeats, a brief network hiccup, or misconfigured timeouts. The cluster then thrashes — elect, fail to stabilize, re-elect — appearing "down" to clients even though every node is running and the data is intact. The fix is always on the liveness side (fix the disk/network, widen/randomize timeouts), never the safety side. Recognizing an election storm as "a liveness stall from timing, not a safety bug or a crashed cluster" is exactly the categorical distinction from file 01, and it directs operators to the right remedy instead of, say, restarting nodes (which often makes it worse by adding more elections).

### 3.4 The cost of a leaderless period

Without a leader, a Raft cluster cannot make progress — no new entries can be appended or committed until a new leader is elected. So every leader failure incurs an *unavailability window* equal to the detection time (election timeout) plus the election time (typically one or two round-trips). This is the concrete cost of Raft's strong-leader design: leader failure means a brief outage. It is a deliberate tradeoff — the strong leader buys understandability and simple reasoning at the cost of a failover gap. Systems that cannot tolerate even brief write unavailability sometimes use leaderless designs (like EPaxos or Dynamo-style stores), accepting more complexity or weaker consistency in exchange. Understanding that "strong leader ⟹ failover gap" is essential for setting expectations: a Raft cluster is *highly available over time* (it recovers from any minority failure) but has *brief write pauses at each leader change*, and the election-timeout tuning directly controls the length of those pauses.

---

### 3.5 The rules as a review checklist

As with Paxos, the value of enumerating what breaks without each rule is that it doubles as a *design-review checklist*. When you evaluate any leader-based replication design — your own, a colleague's, or a vendor's — run down Raft's rules and ask whether the design has an equivalent: Is there a monotonic term/epoch fencing stale leaders? Is there an up-to-date restriction preventing a behind-log candidate from winning? Is critical state persisted before replies? Are only current-term entries directly committed? Is there a consistency check keeping follower logs aligned? A "no" to any of these points at a specific, known failure mode (split-brain, lost committed data, double-vote, overwritten commit, silent divergence). This checklist transforms "does this design do consensus correctly?" from an intimidating open question into five concrete, checkable questions — which is precisely the kind of leverage that understanding Raft's rules provides.

### 3.6 Why "just use a leader" isn't enough

A tempting oversimplification is "consensus is easy — just have one leader make all decisions." Raft shows why this is insufficient without its full machinery. *Which* server is leader must be agreed (election, not assumed); the leader must be *prevented* from acting if it's stale (term fencing); a *new* leader must be guaranteed to have committed history (election restriction); and the leader's decisions must be *durable* against its own crash (majority replication, persist-before-reply). "Just use a leader" omits all four, and each omission is a data-loss or split-brain waiting to happen. Raft's contribution is precisely the *disciplined* version of "use a leader" — one where leadership is safely elected, safely fenced, safely complete, and safely durable. The gap between the naive idea and Raft's disciplined realization is exactly the gap where home-grown coordination fails.

## 4. Side-by-side comparison

The tables below serve two purposes: to summarize Raft's own moving parts (states, RPCs, safety properties) in scannable form, and to position Raft against its alternatives (Paxos, naive replication). The most valuable comparison is Raft-vs-Paxos, because it clarifies that the two are *equivalent in guarantees* and differ only in *packaging* — a distinction that prevents both the error of thinking Raft is more powerful and the error of thinking the choice between them is momentous. For most teams, the choice reduces to "Raft is easier to implement and reason about," and the tables show exactly which of its properties (mandatory leader, no gaps, in-order commit, two RPCs) deliver that ease.

The tables below contrast Raft's states, RPCs, and safety properties, and compare Raft with Paxos and with a naive replication scheme. Read them as decision aids and as a map of how Raft's pieces fit together.

A meta-note on reading these tables: the most useful mental exercise is to *locate the correspondences* across the Raft-internal tables and the comparison tables. Notice that RequestVote (Table 4.2) enforces Election Safety and Leader Completeness (Table 4.3), that AppendEntries enforces Log Matching, and that both map to Paxos phases (Table 4.4). The tables are not independent lists but different views of one integrated design — the RPCs enforce the properties, which distinguish Raft from naive replication, and which correspond to Paxos's mechanisms. Reading them as an integrated whole, rather than four separate references, is what turns a pile of facts into a coherent understanding of how Raft's pieces interlock.

### 4.1 The three server states

| State | Role | Initiates? | Transitions to |
|---|---|---|---|
| **Follower** | Passive; responds to leader/candidate RPCs | No | Candidate (on election timeout) |
| **Candidate** | Seeking election; sends RequestVote | Yes (election) | Leader (majority votes) / Follower (sees leader/higher term) / Candidate (split vote) |
| **Leader** | Sole authority; sends AppendEntries | Yes (replication) | Follower (sees higher term) |

The transitions are triggered by exactly three events — timeout, election win, and seeing a higher term/legitimate leader — which is the entire control flow of Raft. The small size of this state machine is a major source of Raft's understandability.

A useful way to *use* the state table is to trace your own system's behavior through it during an incident. If your cluster is misbehaving, ask: which state is each server in, and what triggered its last transition? Frequent follower→candidate transitions signal election instability (timeout/disk/network issues); a leader repeatedly stepping down to follower signals it keeps discovering higher terms (a competitor is challenging it, or its own term is stale). The table, read as a diagnostic tool rather than just a summary, turns "the cluster is acting weird" into "server X keeps transitioning from Y to Z, triggered by W" — a precise, actionable observation. This diagnostic use of the state model is one of the practical payoffs of Raft's small, well-defined state machine.

### 4.2 The two RPCs

| | RequestVote | AppendEntries |
|---|---|---|
| Sent by | Candidate | Leader |
| Purpose | Win an election | Replicate entries / heartbeat |
| Key args | term, candidateId, lastLogIndex, lastLogTerm | term, leaderId, prevLogIndex, prevLogTerm, entries[], leaderCommit |
| Receiver checks | term ok? not voted? candidate up-to-date? | term ok? log matches at prevLogIndex? |
| Success means | Vote granted | Entries appended (consistency check passed) |
| Analogous Paxos phase | Phase 1 (prepare) | Phase 2 (accept) |

Raft has only *two* RPCs (plus InstallSnapshot for compaction), which is remarkably few for a full consensus system — another deliberate simplification. RequestVote establishes leadership (Paxos Phase 1); AppendEntries replicates and heartbeats (Paxos Phase 2). Everything the algorithm does is one of these two exchanges.

A subtle but important point about the two RPCs: they are designed to be *idempotent and safe to retry*, which is essential because the network can lose, duplicate, and reorder them. A RequestVote received twice from the same candidate in the same term yields the same vote (the server already voted for that candidate). An AppendEntries received twice, or out of order, is handled by the consistency check and the truncate-only-on-conflict logic, so duplicates and stale copies don't corrupt the log. This idempotency is not accidental — it is a deliberate design requirement, because a consensus protocol that assumed reliable, exactly-once, in-order delivery would be unusable on a real network. The AGENTS.md rule "assume messages can be lost, duplicated, delayed, and reordered" is baked into how the RPCs are specified, and getting the idempotency right (especially the truncate-only-on-conflict detail) is a common implementation challenge.

### 4.3 The five safety properties (summary)

| Property | Statement | Enforced by |
|---|---|---|
| **Election Safety** | ≤1 leader per term | One vote/server/term + majority |
| **Leader Append-Only** | Leader never overwrites its log | Leader log authoritative |
| **Log Matching** | Same (index,term) ⇒ identical prefixes | Consistency check + one entry/index/term |
| **Leader Completeness** | Committed entries in all future leaders | Election restriction + quorum intersection |
| **State Machine Safety** | Same index ⇒ same applied command | All of the above + in-order apply |

The two-RPC design (RequestVote, AppendEntries) is worth pausing on as a deliberate minimization. A full consensus system — election, replication, heartbeats, log repair, commit propagation — is expressed in just *two* message types (plus InstallSnapshot for compaction). Contrast this with the mental overhead of tracking Paxos's prepare/promise/accept/accepted plus the various optimizations, or a home-grown protocol's ad-hoc message zoo. Fewer message types means fewer interactions to reason about, fewer handlers to implement, and fewer places for bugs to hide. AppendEntries in particular does triple duty (replicate entries, send heartbeats, propagate commit index), which consolidates what could have been three separate mechanisms into one. This economy of message types is a concrete, countable dimension of Raft's understandability, and it directly reduces implementation surface area.

### 4.4 Raft vs. Paxos

| Aspect | Raft | Paxos (Multi-Paxos) |
|---|---|---|
| Design goal | Understandability | Minimality, generality |
| Leadership | Mandatory, central to design | Optional (safety without it); leader for liveness |
| Log | No gaps; commit in order | May have gaps; commit out of order |
| Leadership clock | Term | Ballot / proposal number |
| Log repair | Leader forces its log onto followers | Adopt-highest-accepted per slot |
| Election safety | Up-to-date-log election restriction | Adopt existing values in Phase 1 |
| RPCs | Two (RequestVote, AppendEntries) | Prepare, Accept |
| Reputation | Easier to implement correctly | Powerful but subtle |
| Guarantees | Identical to Multi-Paxos | Identical to Raft |

Raft and Paxos provide the *same guarantees*; the table's differences are about *packaging and constraints*, not capability. Raft's mandatory strong leader, no-gap log, and in-order commit are constraints that trade Paxos's generality for a design you can reason about and implement correctly. The election restriction (Raft) and adopt-highest rule (Paxos) are two solutions to the identical problem of not losing committed entries across leader changes.

One row in the Raft-vs-Paxos table deserves special emphasis: "Guarantees — Identical." It is easy, given Raft's popularity, to assume it is somehow *better* than Paxos in capability. It is not. Anything Paxos can do, Raft can do, and vice versa; they are equivalent in the guarantees they provide (agreement, validity, conditional termination) and in their fault tolerance (2f+1 tolerates f). Raft's win is entirely in the *human* dimension — understandability, implementability, teachability — which, as §2 argued, translates into fewer implementation bugs and thus *safer systems in practice*. But when someone asks "is Raft more consistent / more available / more powerful than Paxos?", the correct answer is "no — they are equivalent; Raft is easier to get right." Holding this distinction prevents both overrating Raft and underrating the (still substantial) value of its understandability.

### 4.5 Raft vs. naive primary-backup replication

| Aspect | Raft | Naive primary-backup |
|---|---|---|
| Leader selection | Majority election, up-to-date restriction | Manual or timeout-based promotion |
| Split-brain safety | Term fencing + majority | Prone to dual primaries |
| Committed-data durability | Majority + Leader Completeness | Can lose un-replicated writes |
| Partition behavior | Minority stalls safely | Both sides may accept writes |
| Failover | Automatic, safe | Often manual or unsafe |

A naive "promote a backup if the primary is silent" scheme is exactly the split-brain generator file 01 warned against. Raft's majority-based election plus term-fencing is what makes automatic failover *safe* — the difference between a real HA design and a data-loss incident waiting to happen.

---

## 5. How it works — step by step

This section presents Raft as implementable Go pseudocode, organized around the two RPCs (the heart of the algorithm) and the drivers that use them. The order is deliberate: state first (§5.1), then the two RPC *handlers* that enforce safety (§5.2–5.3), then the *drivers* that invoke them for election and replication (§5.4–5.5), then the subtle commit rule (§5.6), and finally the machinery that makes it a usable service (§5.7–5.10). As with the Paxos file, watch for two things in every snippet: the *term comparisons* (Raft's universal safety check) and the *persist-before-reply* discipline (crash-recovery safety). Almost every safety property is enforced by one of these two mechanisms, and almost every implementation bug is a violation of one of them.

A note on why Raft is worth reading at the code level in a way Paxos often is not: Raft is *meant* to be implemented, and its pseudocode maps almost directly to working code (the paper even includes a condensed "cheat sheet" of the RPCs and rules). Where Paxos's paper leaves much to the implementer, Raft's is prescriptive enough that these snippets are close to what you would actually write. This is the understandability goal made concrete — the algorithm's structure and its implementation are close enough that reading one teaches the other.

This section walks through Raft with Go pseudocode, building from the server state, through the two RPC handlers (the heart of the algorithm), into election and replication drivers, and finishing with the commit rule and its subtle previous-term case. For each snippet, focus on the term checks and durable-state writes — that is where Raft safety lives.

### 5.1 Server state and persistent fields

The starting point for any Raft implementation is getting the *state* right — what each server remembers, and which parts survive a crash. This snippet defines that state, and the persistent-versus-volatile distinction it draws is the foundation of crash-recovery safety. Every Raft server maintains persistent state (survives restart) and volatile state. The persistent fields — currentTerm, votedFor, and the log — must be saved before responding to RPCs.

```go
// RaftServer holds the state of one node. Fields marked PERSISTENT must be
// written to stable storage BEFORE responding to any RPC, or a crash-restart
// could violate Election Safety (double vote) or lose committed entries.
type RaftServer struct {
    mu sync.Mutex

    // PERSISTENT state (write to disk before replying):
    currentTerm uint64     // latest term this server has seen
    votedFor    int        // candidateId voted for in currentTerm (-1 = none)
    log         []LogEntry // log entries; index 1..N (index 0 is a sentinel)

    // VOLATILE state (all servers):
    commitIndex uint64 // highest log index known committed
    lastApplied uint64 // highest log index applied to state machine

    // VOLATILE state (leaders only, reinitialized after election):
    nextIndex  []uint64 // for each server, next log index to send
    matchIndex []uint64 // for each server, highest index known replicated

    state    ServerState // Follower, Candidate, or Leader
    peers    []int
    id       int
    applyCh  chan ApplyMsg
    // ... election timer, etc.
}

type LogEntry struct {
    Term    uint64 // term when entry was created (for Log Matching)
    Command []byte // the state-machine command (opaque)
}
```

The three persistent fields are the crux of Raft's crash-recovery safety, exactly analogous to Paxos's acceptor state. `currentTerm` and `votedFor` together prevent double-voting across a restart (which would break Election Safety); the `log` must survive so committed entries are not lost. The `nextIndex`/`matchIndex` arrays are the leader's per-follower bookkeeping for replication, reinitialized on each election because a new leader does not know how far each follower's log matches until it probes.

A note on the volatile-versus-persistent split: it is a genuine optimization, not an accident. Only three things *must* survive a crash for safety — the term (to fence stale action), the vote (to prevent double-voting), and the log (to preserve entries). Everything else (commitIndex, lastApplied, leader bookkeeping) can be *reconstructed* after a restart from the persistent state and fresh communication, so it need not be persisted, saving disk writes on the hot path. commitIndex, for instance, is re-learned from the leader's next AppendEntries; nextIndex/matchIndex are reinitialized on the next election. Understanding *why* each field is or isn't persistent is a good test of understanding Raft's safety: persist exactly what safety requires, and no more, because every persisted write costs latency.

### 5.2 The RequestVote RPC handler

The two RPC handlers (§5.2–5.3) are where Raft's safety is actually enforced, so they merit the closest reading. Each is essentially a sequence of *guards* — checks that reject or accept a request based on term comparisons and log state — followed by a *durable state update* and a reply. The guards encode the safety properties: the RequestVote guards enforce Election Safety and the election restriction; the AppendEntries guards enforce Log Matching and term-fencing. If you understand exactly what each guard checks and why, and why the durable write precedes the reply, you understand where every one of Raft's safety guarantees comes from. These two handlers are the "acceptor" of Raft — the passive, safety-critical logic that, like Paxos's acceptor, must be gotten exactly right, while the drivers (election, replication) that invoke them have more latitude.

The RequestVote handler embodies the election restriction — the safety linchpin of §1.6.

```go
// HandleRequestVote decides whether to grant a vote. It enforces the
// election restriction: only vote for a candidate whose log is at least as
// up-to-date as ours. This is what guarantees Leader Completeness.
func (rf *RaftServer) HandleRequestVote(args RequestVoteArgs) RequestVoteReply {
    rf.mu.Lock()
    defer rf.mu.Unlock()

    // Rule: if the candidate's term is newer, adopt it and become follower.
    if args.Term > rf.currentTerm {
        rf.currentTerm = args.Term
        rf.votedFor = -1
        rf.state = Follower
    }
    reply := RequestVoteReply{Term: rf.currentTerm, VoteGranted: false}

    if args.Term < rf.currentTerm {
        return reply // stale candidate; reject (fencing by term)
    }
    // Grant only if we haven't voted for someone else this term...
    votable := rf.votedFor == -1 || rf.votedFor == args.CandidateID
    // ...AND the candidate's log is at least as up-to-date as ours.
    upToDate := candidateLogUpToDate(args.LastLogTerm, args.LastLogIndex,
        rf.lastLogTerm(), rf.lastLogIndex())
    if votable && upToDate {
        rf.votedFor = args.CandidateID
        rf.persist() // PERSIST currentTerm + votedFor BEFORE replying!
        rf.resetElectionTimer()
        reply.VoteGranted = true
    }
    return reply
}

// candidateLogUpToDate: the candidate is up-to-date if its last-entry term is
// higher, or (same term) its log is at least as long. This is the exact
// comparison that makes the election restriction work.
func candidateLogUpToDate(candTerm, candIdx, myTerm, myIdx uint64) bool {
    if candTerm != myTerm {
        return candTerm > myTerm
    }
    return candIdx >= myIdx
}
```

Two things are load-bearing. The `upToDate` check is the election restriction: a voter refuses a candidate whose log is behind its own, which (by quorum intersection) guarantees any winner has all committed entries. The `rf.persist()` *before* the reply ensures a crash after voting does not let the server vote again in the same term after restart — protecting Election Safety. The term-adoption logic at the top ("if candidate's term is newer, become follower") is the universal term-comparison rule that keeps the cluster consistent about the current term.

One more observation about the RequestVote handler: the *order* of its checks matters for correctness. First adopt a newer term (and revert to follower); then reject if the term is now stale; then check the vote-and-up-to-date conditions. Getting this order wrong — for example, checking the vote before adopting a newer term — can cause a server to wrongly refuse a legitimate vote or to vote in an old term. The term-adoption-first ordering ensures the server is always reasoning in the *latest* term it knows about before making any vote decision. This kind of check-ordering subtlety pervades Raft implementations and is a frequent source of bugs; the paper's condensed rules specify the order precisely, and deviating from it, even in a way that "looks equivalent," often is not. When implementing, follow the paper's ordering exactly rather than "simplifying" it.

### 5.3 The AppendEntries RPC handler

The AppendEntries handler performs the consistency check that enforces Log Matching, and handles heartbeats.

```go
// HandleAppendEntries processes replication and heartbeats. It enforces the
// Log Matching consistency check and only accepts entries from a current
// leader. Empty entries[] is a heartbeat.
func (rf *RaftServer) HandleAppendEntries(args AppendEntriesArgs) AppendEntriesReply {
    rf.mu.Lock()
    defer rf.mu.Unlock()

    reply := AppendEntriesReply{Term: rf.currentTerm, Success: false}
    if args.Term < rf.currentTerm {
        return reply // stale leader; reject (fencing by term)
    }
    // Valid leader for this (or newer) term: adopt term, become follower.
    if args.Term > rf.currentTerm {
        rf.currentTerm = args.Term
        rf.votedFor = -1
    }
    rf.state = Follower
    rf.resetElectionTimer() // heartbeat received: don't start an election

    // CONSISTENCY CHECK: our log must match at prevLogIndex/prevLogTerm.
    if args.PrevLogIndex > rf.lastLogIndex() ||
        rf.log[args.PrevLogIndex].Term != args.PrevLogTerm {
        return reply // logs diverge here; leader will retry with lower index
    }
    // Append entries, truncating any conflicting suffix (Log Matching).
    for i, entry := range args.Entries {
        idx := args.PrevLogIndex + 1 + uint64(i)
        if idx <= rf.lastLogIndex() && rf.log[idx].Term != entry.Term {
            rf.log = rf.log[:idx] // conflict: truncate from here
        }
        if idx > rf.lastLogIndex() {
            rf.log = append(rf.log, entry)
        }
    }
    rf.persist() // PERSIST log before replying success

    // Advance commit index to min(leaderCommit, our last new entry).
    if args.LeaderCommit > rf.commitIndex {
        rf.commitIndex = min(args.LeaderCommit, rf.lastLogIndex())
        rf.applyCommitted() // apply newly-committed entries in order
    }
    reply.Success = true
    return reply
}
```

The consistency check (`rf.log[args.PrevLogIndex].Term != args.PrevLogTerm`) is the enforcement of Log Matching: the follower accepts new entries only if its log agrees with the leader's at the immediately-preceding entry. If it disagrees, the follower rejects, and the leader will retry with a smaller `prevLogIndex` (§5.5), walking back until the logs align. The truncation-on-conflict (`rf.log = rf.log[:idx]`) is how a follower with divergent entries is brought back into line with the authoritative leader — the "leader forces its log onto followers" mechanism. Note again `rf.persist()` before replying success, and `resetElectionTimer()` on every valid AppendEntries (this is how heartbeats suppress elections).

A subtlety in the AppendEntries handler that catches implementers: the consistency check and the truncation must be done carefully to avoid truncating entries that actually match. A naive implementation that *always* truncates from `prevLogIndex+1` and re-appends can accidentally delete committed entries if an old/duplicate AppendEntries arrives out of order. The correct logic (shown in the loop) only truncates at the *first* point where an existing entry's term *conflicts* with the incoming entry — matching entries are left untouched, and only genuinely divergent suffixes are removed. This "truncate only on conflict" detail is essential: because the network can deliver stale or duplicate AppendEntries, blindly overwriting could destroy good data. It is one of several places where the paper's prose ("delete conflicting entries") must be implemented precisely to avoid a subtle bug, and it is a common failure in student implementations.

Another detail: the handler resets the election timer on *any* valid AppendEntries, including empty heartbeats, and *before* doing the consistency check work. This is what lets a live leader suppress elections continuously — every heartbeat, even one that carries no entries, tells followers "I'm still here, don't start an election." The ordering matters: reset the timer as soon as you confirm the sender is a legitimate current-or-newer-term leader, so that even an AppendEntries that fails the consistency check (and returns false) still counts as leader contact and defers the follower's election. A follower that started an election just because an AppendEntries failed its consistency check would cause needless leadership churn.

### 5.4 Driving an election

The two drivers that follow (§5.4 election, §5.5 replication) are the *active* logic that invokes the handlers — the "proposer" side of Raft, to continue the Paxos analogy. Unlike the handlers, which are strictly safety-critical, the drivers have some latitude: how aggressively to retry, how to batch, when to give up. But they must respect the term rules (step down on a higher term) and the majority requirement (proceed only on a quorum). Watching how the drivers use the handlers — the election driver collecting a majority of RequestVote grants, the replication driver collecting a majority of AppendEntries successes — makes concrete the "wait for a quorum, not everyone" principle that gives Raft its fault tolerance. When a follower's election timeout fires, it becomes a candidate and drives an election.

```go
// startElection transitions to candidate and requests votes. On a majority,
// it becomes leader. Called when the election timer fires.
func (rf *RaftServer) startElection() {
    rf.mu.Lock()
    rf.currentTerm++            // new term
    rf.state = Candidate
    rf.votedFor = rf.id         // vote for self
    rf.persist()                // PERSIST before soliciting votes
    term := rf.currentTerm
    args := RequestVoteArgs{
        Term: term, CandidateID: rf.id,
        LastLogIndex: rf.lastLogIndex(), LastLogTerm: rf.lastLogTerm(),
    }
    rf.resetElectionTimer()     // random timeout for the NEXT election
    rf.mu.Unlock()

    votes := 1 // own vote
    for _, peer := range rf.peers {
        go func(p int) {
            reply := rf.sendRequestVote(p, args)
            rf.mu.Lock()
            defer rf.mu.Unlock()
            if reply.Term > rf.currentTerm { // discovered a higher term
                rf.currentTerm = reply.Term
                rf.state = Follower
                rf.votedFor = -1
                rf.persist()
                return
            }
            if rf.state == Candidate && rf.currentTerm == term && reply.VoteGranted {
                votes++
                if votes > len(rf.peers)/2+... /* majority */ {
                    rf.becomeLeader()
                }
            }
        }(peer)
    }
}
```

The election logic shows the three candidate outcomes: it becomes leader on a majority (`becomeLeader`), reverts to follower if it discovers a higher term in a reply, and (implicitly, via the re-armed random timer) starts a new election if this one times out without a winner. The `rf.persist()` before soliciting votes ensures the term increment and self-vote survive a crash. The randomized `resetElectionTimer()` is what makes split votes self-resolving — each candidate will retry at a different random time.

A deeper point about the election driver: it embodies Raft's decision to make elections *cheap and frequent-safe* rather than *rare and expensive*. Because an election is just one round of RequestVote (a single round-trip to a majority), and because the randomized timeout makes split votes self-resolving, Raft can afford to elect whenever a leader is suspected — the cost of a spurious election is small (one wasted round-trip plus a brief leaderless moment), so the algorithm errs toward electing rather than risking a long stall under a dead leader. This is a different philosophy from systems that treat leader election as a heavyweight, avoid-at-all-costs event. Raft's cheap elections are enabled by the two-RPC minimalism and the up-front safety of the election restriction: because *any* winner is guaranteed safe (it has all committed entries), the algorithm can be liberal about *when* to elect without risking correctness. Cheap-and-safe elections are a subtle but important design choice that flows from the strong-leader-plus-election-restriction structure.

Observe also how the driver handles the *discovering a higher term* case in vote replies: it immediately steps down to follower and adopts the higher term. This is the universal term rule again, and it is what makes concurrent elections converge — if two candidates are competing and one sees the other's higher term (or a third party's), it yields. Combined with the one-vote-per-term rule and randomized timeouts, this ensures that even when multiple servers become candidates, the situation resolves quickly to a single leader rather than persisting as contention. The term comparison is doing the coordinating work, silently, in every reply.

### 5.5 Leader replication and the nextIndex mechanism

The replication driver is the workhorse that runs continuously while a server leads — it is invoked periodically (for heartbeats) and on new client commands (to replicate them), maintaining each follower's log in agreement with the leader's. Its two data structures, nextIndex and matchIndex, are the leader's model of each follower: nextIndex is a guess about where to send from (corrected by back-off), matchIndex is confirmed knowledge of what is replicated (used for commit decisions). Keeping these accurate under concurrent RPCs, failures, and out-of-order replies is a real implementation challenge, and it is where much of the per-follower bookkeeping complexity of a production Raft lives. A leader replicates entries to each follower, using `nextIndex` to track where each follower's log matches and backing off on rejection.

```go
// replicateTo sends AppendEntries to one follower, backing off nextIndex on
// rejection until the logs align, then advancing on success. This is how a
// leader brings a divergent follower's log into agreement.
func (rf *RaftServer) replicateTo(peer int) {
    rf.mu.Lock()
    if rf.state != Leader {
        rf.mu.Unlock()
        return
    }
    ni := rf.nextIndex[peer]
    args := AppendEntriesArgs{
        Term: rf.currentTerm, LeaderID: rf.id,
        PrevLogIndex: ni - 1, PrevLogTerm: rf.log[ni-1].Term,
        Entries: rf.log[ni:], LeaderCommit: rf.commitIndex,
    }
    rf.mu.Unlock()

    reply := rf.sendAppendEntries(peer, args)

    rf.mu.Lock()
    defer rf.mu.Unlock()
    if reply.Term > rf.currentTerm {
        rf.currentTerm = reply.Term // stepped down; a newer term exists
        rf.state = Follower
        rf.persist()
        return
    }
    if reply.Success {
        rf.matchIndex[peer] = args.PrevLogIndex + uint64(len(args.Entries))
        rf.nextIndex[peer] = rf.matchIndex[peer] + 1
        rf.advanceCommitIndex() // maybe a new entry is now on a majority
    } else {
        rf.nextIndex[peer]-- // consistency check failed: back off and retry
    }
}
```

The `nextIndex` back-off (`rf.nextIndex[peer]--` on failure) is how a leader *finds* the point where a follower's log diverges: it retries with successively lower `prevLogIndex` until the consistency check passes, then ships all entries from that point, overwriting the follower's conflicting suffix. `matchIndex` tracks confirmed replication and feeds the commit-index advancement. (Production implementations optimize the back-off to skip whole conflicting terms at once, rather than decrementing one index at a time, but the principle is identical.)

The concurrency in the election driver deserves comment because it is where implementations commonly race. RequestVote RPCs are sent to peers *in parallel* (each in a goroutine), and their replies arrive concurrently, all trying to increment the shared `votes` count and possibly trigger `becomeLeader`. This shared mutable state (`votes`, `state`, `currentTerm`) must be mutex-protected, and the code must guard against *stale* replies — a reply for term 4 arriving after the server has already moved to term 5 must be ignored (the `rf.currentTerm == term` check). Forgetting this check causes a classic bug where a late vote reply from an old election wrongly promotes a server that has since become a follower in a newer term. Consensus code is concurrent code, and the election driver is a prime spot for data races and stale-reply bugs — run it under `-race` and always validate that a reply still pertains to the current term and state before acting on it.

### 5.6 The commit rule (with the previous-term subtlety)

The `replicateTo` function also embodies the "step down on higher term" rule that keeps leadership singular. If a follower's reply carries a higher term, the leader immediately reverts to follower and adopts that term — it has discovered that a newer regime exists (perhaps a partition healed and a leader was elected elsewhere). This is the same universal term rule seen in every handler, now on the *leader's* side: a leader is never above the law of terms; the moment it sees a higher one, it steps down. This is what prevents two leaders from coexisting after a partition heals — the older-term leader, upon its first contact with the newer-term majority, learns it has been superseded and yields. Without this check, a stale leader could keep trying to replicate indefinitely, contributing to churn; with it, stale leadership self-corrects on first contact.

Advancing the commit index is where the subtle §1.7 rule lives: only count-commit current-term entries.

```go
// advanceCommitIndex advances commitIndex to the highest N such that a
// MAJORITY have matchIndex >= N AND log[N].Term == currentTerm. The
// current-term check is the CRUCIAL §1.7 rule: a leader may NOT commit a
// previous-term entry by replica-count alone (it could be overwritten by a
// future leader that lacks it). Previous-term entries commit indirectly,
// once a current-term entry above them is committed.
func (rf *RaftServer) advanceCommitIndex() {
    for n := rf.lastLogIndex(); n > rf.commitIndex; n-- {
        if rf.log[n].Term != rf.currentTerm {
            continue // NEVER count-commit a previous-term entry directly
        }
        count := 1 // leader itself
        for _, m := range rf.matchIndex {
            if m >= n {
                count++
            }
        }
        if count > len(rf.peers)/2+... /* majority */ {
            rf.commitIndex = n
            rf.applyCommitted()
            return
        }
    }
}
```

The single line `if rf.log[n].Term != rf.currentTerm { continue }` is the fix for the §1.7 safety bug. Without it, a leader could mark an old-term entry committed merely because it is on a majority, and a future leader lacking that entry could later overwrite it — losing a "committed" entry. With it, previous-term entries are committed only *indirectly*, when a current-term entry above them reaches a majority, at which point the election restriction guarantees their survival. This is the most subtle correctness point in Raft, and a favorite source of implementation bugs and interview questions.

It is worth internalizing *why* the commit-index scan goes from the highest index downward and stops at the first committable N. The leader wants the *highest* index that is both on a majority and from its current term, because committing index N implicitly commits everything before it (Log Matching guarantees the prefix is identical). Scanning downward finds that highest N efficiently. The current-term filter (`log[n].Term != currentTerm → continue`) is applied at each candidate index, so an old-term entry high in the log is skipped, but once a current-term entry is found committable, everything beneath it — including those skipped old-term entries — is committed indirectly. This is the mechanism that makes previous-term entries safe: they ride along under a current-term commit, protected retroactively by the election restriction. The single `continue` line encodes the entire §1.7 subtlety, which is why it is simultaneously the most important and most easily-omitted line in a Raft implementation.

A final subtlety in the commit rule: the downward scan and the current-term filter together handle a tricky case correctly. Suppose the leader's log has, from bottom to top, several old-term entries and then a couple of current-term entries, with replication states varying. The scan starts at the top (highest index), skips any current-term entry not yet on a majority, continues past old-term entries (never count-committing them), and commits at the first current-term entry that *is* on a majority. Committing there advances commitIndex to that index, which — because commitIndex is a single high-water mark — implicitly commits *everything below it*, including the old-term entries, safely. So a single commitIndex advance to a current-term entry retroactively commits all the older entries beneath it in one stroke. This is why the rule works with a simple high-water-mark commitIndex rather than needing per-entry commit tracking: committing index N means "everything through N is committed," and the current-term filter just ensures N itself is a safely-committable current-term entry.

### 5.7 Becoming leader and the no-op entry

The transition into leadership (§5.7) and the applying/reading machinery around it are where the algorithm's correctness meets its usability. A leader that has just won must set up its per-follower bookkeeping, close the previous-term commit gap, and establish a read baseline — all before it is fully operational. The no-op entry is the elegant device that accomplishes the middle of these. On winning an election, a leader initializes its state and (in practice) appends a no-op to commit the previous term's entries.

```go
// becomeLeader initializes leader state after winning an election. Appending
// a no-op entry in the new term lets the leader indirectly commit any
// leftover previous-term entries (per §1.7) without waiting for a real client
// command, closing the previous-term commit gap quickly.
func (rf *RaftServer) becomeLeader() {
    rf.state = Leader
    for i := range rf.peers {
        rf.nextIndex[i] = rf.lastLogIndex() + 1 // optimistic: assume match
        rf.matchIndex[i] = 0                     // known-replicated: none yet
    }
    // Append a no-op entry in the current term (common practice).
    rf.log = append(rf.log, LogEntry{Term: rf.currentTerm, Command: noop})
    rf.persist()
    rf.broadcastHeartbeats() // assert authority immediately
}
```

The no-op trick is a practical elaboration of the §1.7 rule. Because a leader can only *directly* commit current-term entries, entries left uncommitted by a previous leader would linger until the next real client command arrives. Appending a no-op immediately gives the leader a current-term entry to commit, which — once on a majority — indirectly commits all the previous-term entries beneath it. This both closes the previous-term gap promptly and lets the new leader confirm it can make progress. The `nextIndex` initialization to `lastLogIndex()+1` is optimistic (assume followers match), with the back-off of §5.5 correcting it where they don't.

The `nextIndex` initialization in `becomeLeader` — optimistic (`lastLogIndex+1`) for nextIndex, pessimistic (`0`) for matchIndex — encodes a sensible default: *assume* each follower's log matches yours (so start sending from the end), but *know* nothing is confirmed replicated yet (so matchIndex starts at 0 and only advances on confirmed success). The optimism is corrected cheaply by the back-off of §5.5 when a follower's log actually diverges. This optimistic-with-correction pattern is efficient because *most* followers usually do match the leader (they were following the previous leader too), so starting from the end and only backing off for the exceptions is far cheaper than probing every follower from the beginning. It is another small design choice that favors the common case while remaining correct in the uncommon one.

The no-op-on-election technique also interacts nicely with linearizable reads. A newly-elected leader cannot safely serve reads until it knows it has committed something in its own term (which confirms it has the latest committed state and is genuinely the current leader). Committing the no-op provides exactly this confirmation: once the no-op commits, the leader knows its log is up to date through its own term and it can begin serving linearizable reads via the read-index technique. So the no-op serves triple duty: it commits leftover previous-term entries, confirms the leader can make progress, and establishes the read baseline. A single one-entry append accomplishes all three, which is why it is a near-universal practice in production Raft implementations.

### 5.8 Applying committed entries to the state machine

The last few snippets (§5.8–5.10) are about turning the replicated log into a *usable service* — applying entries to the state machine, driving the election timer, and serving reads correctly. These are where Raft meets the application, and they are exactly the parts that a from-the-paper implementation must add and that naive implementations most often get subtly wrong (non-deterministic apply, spurious elections from mistuned timers, stale reads from unconfirmed leadership). If §5.2–5.7 are "Raft the consensus algorithm," §5.8–5.10 are "Raft the service," and both halves are needed for a working system. Committed entries are applied to the state machine in order, deterministically, on every server.

```go
// applyCommitted applies all newly-committed entries to the state machine,
// strictly in log order. Because logs are identical (Log Matching) and the
// state machine is deterministic, every server reaches identical state —
// the replicated-state-machine guarantee.
func (rf *RaftServer) applyCommitted() {
    for rf.lastApplied < rf.commitIndex {
        rf.lastApplied++
        entry := rf.log[rf.lastApplied]
        // Deliver to the state machine via applyCh. The state machine MUST be
        // deterministic (no wall clock, no randomness) or replicas diverge.
        rf.applyCh <- ApplyMsg{
            CommandValid: true,
            Command:      entry.Command,
            CommandIndex: rf.lastApplied,
        }
    }
}
```

The strict in-order application (`lastApplied` advancing one at a time up to `commitIndex`) is what turns identical logs into identical state. The determinism requirement is the same one from file 01: the state machine must be a pure function of (state, command), with no wall clock, randomness, or nondeterministic iteration, or two servers applying the identical entry could diverge. This is the final link in the replicated-state-machine chain: consensus gives identical ordered logs, deterministic in-order application gives identical state.

The strict in-order application also explains a subtle client-facing behavior: a client that submits a command and gets an acknowledgment knows the command is committed *and* applied, in a well-defined position relative to all other commands. This is what makes the replicated state machine *linearizable* — operations appear to take effect atomically in a single global order (the log order), and every replica reflects that same order. But it also means a client must be prepared for its command to be *committed but its acknowledgment lost* (if the leader crashes after commit but before replying). This is why real systems pair Raft with *client-request deduplication*: each client request carries a unique ID, and the state machine records which IDs it has applied, so a retried request (from a client that missed the ack) is recognized as a duplicate and not applied twice. This turns at-least-once client retries into effectively-once execution — the same idempotency theme from file 01, essential for correct client interaction with any consensus system.

### 5.9 The election timer loop

A background loop drives the election timeout, the engine of Raft's liveness.

```go
// electionTicker starts an election if no valid leader contact is heard
// within a RANDOMIZED timeout. The randomization is what makes split votes
// self-resolving (file-01 escape route: randomization breaks symmetry).
func (rf *RaftServer) electionTicker() {
    for {
        timeout := randomTimeout(150*time.Millisecond, 300*time.Millisecond)
        time.Sleep(timeout)
        rf.mu.Lock()
        if rf.state != Leader && rf.timedOut() {
            rf.mu.Unlock()
            rf.startElection()
        } else {
            rf.mu.Unlock()
        }
    }
}
```

The randomized timeout range (here 150–300 ms) is Raft's key liveness parameter. It must exceed typical network round-trip time (so transient delays don't trigger spurious elections) and the heartbeat interval must be well below it (so a live leader's heartbeats reliably prevent elections). The randomization within the range is what breaks the symmetry that would otherwise cause repeated split votes — each server waits a different amount, so one usually gets ahead and wins. This tiny function is where Raft's liveness (and its escape from FLP via partial synchrony plus randomization) is implemented.

The tension embedded in the election-timer parameters is worth making explicit because tuning it is a real operational skill. The election timeout must satisfy: `broadcastTime ≪ electionTimeout ≪ MTBF`, where broadcastTime is the round-trip to persist and reply, and MTBF is the mean time between server failures. The left inequality (broadcast ≪ election) ensures heartbeats reliably reach followers before their timers fire, preventing spurious elections. The right inequality (election ≪ MTBF) ensures the cluster spends most of its time with a stable leader rather than electing. Typical values — broadcastTime around 0.5–20 ms, electionTimeout 150–300 ms, MTBF of months — satisfy both comfortably. When a cluster suffers election storms, it is almost always because the left inequality is violated (slow disks or network make broadcastTime approach the election timeout), and the fix is either faster storage or a longer election timeout. This inequality is the single most useful operational formula for running Raft.

### 5.10 Linearizable reads

A subtle point: serving *reads* correctly requires care, because a stale ex-leader could serve old data. Here is the read-index approach.

```go
// linearizableRead ensures a read reflects all committed writes by confirming
// the server is STILL the leader (via a heartbeat round) before serving. A
// naive "just read from the leader" can return stale data if this server was
// deposed but doesn't know it yet.
func (rf *RaftServer) linearizableRead(key string) (string, error) {
    rf.mu.Lock()
    if rf.state != Leader {
        rf.mu.Unlock()
        return "", ErrNotLeader
    }
    readIndex := rf.commitIndex
    rf.mu.Unlock()
    // Confirm leadership by getting heartbeat acks from a majority NOW.
    if !rf.confirmStillLeaderViaHeartbeat() {
        return "", ErrNotLeader // we were deposed; don't serve stale data
    }
    // Wait until our state machine has applied up to readIndex, then read.
    rf.waitForApplied(readIndex)
    return rf.stateMachine.Get(key), nil
}
```

Linearizable reads are a real-world necessity that the core algorithm does not directly address. A leader that has been partitioned away might still *think* it is leader and serve stale reads. The read-index technique confirms — via a fresh round of heartbeats acknowledged by a majority — that the server is *still* the leader at read time, before serving. A cheaper variant uses a *leader lease* (serve reads without a round-trip while a time-bounded lease holds), which trades a clock-synchrony assumption for lower read latency — the same lease-and-fencing tension we will explore fully in the locks file. Getting reads right is a common gap in naive Raft deployments and a source of subtle linearizability violations.

---

## 6. Mental models / diagrams

Diagrams are especially powerful for Raft because so much of the algorithm is about *dynamics over time* — elections unfolding, logs converging, terms fencing. The five below capture the key dynamics; complement them with the interactive raft.github.io visualization, which animates these same behaviors live. The goal is to make "election," "log repair," "previous-term hazard," and "term fencing" into things you can *picture in motion*, not just describe.

The diagrams below turn Raft's states, elections, and replication into pictures. The server-state machine, the election sequence, and the log-replication/repair diagram are the ones to internalize; if you can redraw them and narrate the term-fencing and election-restriction logic, you understand Raft.

The diagrams below are best studied in the order presented, because they build on each other: the state machine gives you the vocabulary of states and transitions; the election sequence shows a transition (follower→leader) in message detail; the replication diagram shows the leader's steady-state work; the previous-term hazard shows the one place where naive replication goes wrong; and the fencing timeline shows how terms neutralize the stale-leader threat. A useful practice is to *redraw each from memory* after reading, narrating the safety logic aloud — if you can do that for all five, you have internalized Raft at a level that reading alone rarely achieves. The raft.github.io interactive visualization animates these same dynamics and is an excellent complement.

### 6.1 The server state machine

The first diagram — the server state machine — is the one to memorize above all others, because it is the *entire control flow* of Raft in one picture. Everything a Raft server ever does is: sit in one of three states, and transition on one of three triggers. If you can draw this from memory and narrate each transition's trigger and consequence, you have the skeleton onto which every other detail attaches. The three states and the transitions between them — the entire control flow of Raft.

```
                  ┌─────────── times out, starts election ──────────┐
                  │                                                  │
                  ▼                                                  │
            ┌───────────┐  discovers current leader   ┌───────────┐ │
   start ──▶│ FOLLOWER  │◀──── or higher term ─────────│ CANDIDATE │─┘ (split
            └───────────┘                              └───────────┘   vote:
                  ▲                                          │         new term)
                  │ discovers higher term                    │ receives majority
                  │ (steps down)                             ▼  of votes
                  │                                    ┌───────────┐
                  └────────────────────────────────── │  LEADER   │
                                                       └───────────┘
                                                        sends heartbeats;
                                                        replicates entries

  Transitions triggered by: (1) election timeout, (2) winning election,
  (3) seeing a higher term / legitimate leader. Only THREE triggers.
```

Memorize this diagram — it is the entire control flow. Every Raft server is always in exactly one of these three states, and every transition is one of three events. The simplicity here (versus Paxos's fluid roles) is the core of Raft's understandability: you can hold the whole control flow in your head at once.

A useful exercise with the state-machine diagram is to trace *pathological* paths through it, not just the happy one. What happens when a candidate, mid-election, receives an AppendEntries from a leader with an equal or higher term? (It recognizes the leader and reverts to follower — the "discovers current leader" edge.) What happens when a leader receives an AppendEntries or RequestVote with a higher term? (It steps down to follower — the "discovers higher term" edge.) What happens on a split vote? (The candidate's timer re-fires and it starts a new election in a higher term — the self-loop.) Every one of these transitions is triggered by a term comparison or a timeout, and tracing them all convinces you the state machine is *complete* — there is a defined transition for every event in every state, with no gaps where behavior is undefined. That completeness is part of what makes Raft implementable correctly.

### 6.2 A successful election (message sequence)

The message-sequence charts that follow use the convention that time flows downward, each vertical position is a server, and each arrow is a message. Reading them, focus on *which server reaches a majority first* and *what term-comparison each recipient performs* — those two things determine every outcome. The power of these charts is making *interleavings* visible; when debugging a real Raft incident, reconstructing the actual message-sequence chart from logs (ordering events by term and index) is often the single most illuminating step, because the bug is almost always a surprising interleaving that a chart makes obvious. How a follower becomes leader via a majority vote.

```
  S1(follower)  S2(follower)  S3(follower)   (5-node cluster, S1 times out)
     │
     │ election timeout fires; S1 → Candidate, term 4, votes self
     │
     │── RequestVote(term=4, lastLog=...) ──▶ S2
     │── RequestVote(term=4, lastLog=...) ─────────────▶ S3
     │◀─ VoteGranted (S1's log up-to-date) ── S2
     │◀─ VoteGranted ─────────────────────────────────── S3
     │   votes = 3/5 (self + S2 + S3) = MAJORITY → LEADER
     │
     │── AppendEntries (heartbeat, term=4) ──▶ all followers
     │   (resets their timers; suppresses new elections)
     ▼
  S1 is leader for term 4; begins replicating client commands.
```

The election is two exchanges: RequestVote out, VoteGranted back, and the moment a majority is reached, the candidate becomes leader and immediately heartbeats to assert authority. Note S2 and S3 granted votes only because S1's log was up-to-date (the election restriction) — had S1's log been behind, they would have refused, protecting Leader Completeness.

A detail in the election sequence that repays attention is *timing*. S1 wins as soon as it has a majority (3 of 5 in this example), *without waiting* for S4 and S5 to respond. This is the fault-tolerance principle again: you proceed on a majority, never wait for everyone. It means an election completes even if two servers are crashed or partitioned, as long as three (a majority) are reachable. It also means elections are fast — one round-trip to the *fastest* majority, not the slowest node. The randomized timeout ensures usually only one candidate is soliciting, so this fast-majority election is the common case, giving Raft quick, clean failovers when a leader dies.

### 6.3 Log replication and repair

Where the election diagram shows how leadership is *won*, the next diagram shows how the leader *uses* that leadership — replicating entries and repairing followers whose logs have drifted (typically because they followed a previous, now-superseded leader). This is Raft's steady-state work, the thing it does the vast majority of the time, and understanding the consistency-check-plus-backoff repair mechanism is understanding how Raft keeps every follower's log identical to the leader's. How a leader brings a divergent follower's log into agreement via the consistency check and nextIndex back-off.

```
  Leader log:   [1:x][2:y][3:z][4:w]   (index:command)
  Follower log: [1:x][2:y][3:q]        (diverges at index 3!)

  Leader sends AppendEntries(prevLogIndex=3, prevLogTerm=T3, entries=[4:w])
     Follower: my log[3] is "q" (wrong term) → consistency check FAILS → reject
  Leader backs off: nextIndex-- → prevLogIndex=2
     AppendEntries(prevLogIndex=2, prevLogTerm=T2, entries=[3:z, 4:w])
     Follower: my log[2] is "y" (matches!) → truncate from 3, append z,w
  Follower log now: [1:x][2:y][3:z][4:w]   ← matches leader (repaired)

  Log Matching restored: a single matching (index,term) guarantees the
  whole prefix matches, so overwriting the suffix aligns the logs.
```

This is "the leader forces its log onto followers" in action. The consistency check detects divergence (follower's index-3 entry has the wrong term), the nextIndex back-off finds the last agreeing point (index 2), and the follower truncates its conflicting suffix and copies the leader's entries. Because of the Log Matching Property, aligning at one point aligns the entire prefix — this is why the repair works with a single back-off-and-resend.

The replication-and-repair diagram rewards careful study because it shows *why a single back-off suffices in principle* even when logs diverge deeply. The Log Matching Property guarantees that if you find one point where the logs agree (same index and term), the entire prefix agrees. So the leader does not need to compare the whole log — it only needs to walk `nextIndex` back until it finds the first agreeing point, then overwrite everything after. In the worst case (deeply divergent logs) this back-off takes many steps, one index at a time in the naive version, which is why production implementations optimize it to skip entire conflicting terms per round-trip (using extra info in the rejection reply). But the *principle* is simple: find the last agreement point, impose the leader's suffix from there. The elegance is that Log Matching turns "make two arbitrary logs agree" into "find one agreement point and copy forward," a dramatic simplification.

### 6.4 The previous-term commit hazard (why §1.7 matters)

Of all five diagrams, this next one is the most important to study slowly, because it depicts the single subtlest safety point in Raft and the one most likely to appear in an interview or to be omitted from a naive implementation. Trace it twice — once down the ❌ naive path to *see* a committed entry get lost, and once down the ✅ Raft path to see the current-term-commit rule prevent it. The scenario that shows why a leader must not directly commit previous-term entries.

```
  Term 2: S1 leader, replicates [idx2: A] to S1,S2 only (minority), crashes.
          logs:  S1[..,2:A]  S2[..,2:A]  S3[..]  S4[..]  S5[..]

  Term 3: S5 becomes leader (its log was up-to-date among voters S3,S4,S5),
          appends [idx2: B] to itself, then crashes before replicating.

  Term 4: S1 leader again. It sees [idx2:A] is now on S1,S2,S3 (majority).
    ❌ NAIVE: mark idx2:A committed by replica-count → then S1 crashes →
       S5 leader again (term 5), overwrites idx2 with B → COMMITTED A LOST!

    ✅ RAFT:  S1 does NOT commit idx2:A by count (it's a PREVIOUS term).
       Instead S1 appends [idx3: C] (current term 4), commits C on a majority,
       which INDIRECTLY commits idx2:A beneath it. Now any future leader must
       have idx3:C (election restriction) → and thus idx2:A → A is SAFE.
```

This diagram is the visual proof of §1.7. The naive replica-count rule loses a "committed" entry because a future leader that lacks the old-term entry can overwrite it. Raft's rule — commit previous-term entries only *indirectly*, beneath a current-term committed entry — closes the hole, because the election restriction then guarantees any future leader has the anchoring current-term entry and everything beneath it. This is the single subtlest point in Raft, and the diagram is worth studying until the hazard and the fix are both obvious.

The previous-term hazard diagram (§6.4) is the one most worth lingering over, because it is the single hardest idea in Raft and the one most likely to appear in interviews or to bite an implementation. Read it twice: once following the ❌ naive path to see how a committed entry gets lost, and once following the ✅ Raft path to see how the current-term-commit rule saves it. The key realization is *why* the naive path fails: it treats "on a majority" as "committed" for an old-term entry, but a future leader that lacks that entry can still win (because among the servers that vote, the old entry might not be represented in a way that blocks the election) and then overwrite it. Only by anchoring the old entry beneath a *current-term* committed entry does the election restriction guarantee its survival — because now any future leader must have the current-term anchor, and thus everything beneath it. If you can explain this hazard and its fix without notes, you understand the subtlest part of Raft.

It helps to state the general principle the hazard illustrates: *"on a majority" is necessary but not sufficient for commitment across term boundaries.* Commitment in Raft means "will survive all future leader changes," and survival is guaranteed by the election restriction, which only protects entries a future leader is *forced* to have. A future leader is forced to have current-term committed entries (via the up-to-date check against the committing majority) and everything beneath them, but is *not* forced to have an old-term entry that merely happens to be on a majority without such an anchor. So the commit rule aligns "committed" precisely with "protected by the election restriction," which is the real definition of durable in Raft. This alignment is subtle enough that it eluded even careful readers of early Raft descriptions, and it is why the rule is stated so explicitly.

### 6.5 Terms as a fencing timeline

The final diagram ties back to the universal Phase-4 theme of fencing stale actors with a monotonic epoch. It shows the scenario every leader-based system must handle safely: a leader gets partitioned away, a new leader is elected on the majority side, and then the partition heals, bringing two would-be leaders into contact. Watch how the term comparison alone resolves this — no special "detect the old leader and shut it down" logic is needed; the old leader's stale term is simply rejected, and when it sees the higher term, it steps down. How terms fence a partitioned old leader.

```
  Term:    ...3...      | partition |     ...4...
  S1 (old leader, term 3) ─── isolated ───▶ still thinks it's leader
     │  keeps sending AppendEntries(term=3)
     ▼
  Majority side {S2,S3,S4,S5} times out → elects S2 leader in term 4
     │
  Partition heals:
  S1 → S2: AppendEntries(term=3)  →  S2 sees term 3 < 4 → REJECT (stale!)
  S2 → S1: AppendEntries(term=4)  →  S1 sees term 4 > 3 → steps down to
                                       FOLLOWER, adopts term 4
  Result: exactly one leader (S2, term 4); S1 fenced by term. No split-brain.
```

The term is Raft's fencing epoch. A partitioned old leader (S1, term 3) is harmless because its messages carry the stale term 3, which the majority side (now at term 4) rejects; and when S1 hears term 4, it steps down. This is the same monotonic-epoch fencing as Paxos's ballot ratchet and (later) the distributed-lock fencing token — the universal mechanism for rendering stale leaders inert. Split-brain is impossible because only one leader per term can act, and terms only increase.

---

Taken together, these five diagrams form a complete visual model of Raft: the state machine (control flow), the election sequence (how leadership is won), the replication/repair diagram (how logs converge), the previous-term hazard (the subtle safety point), and the fencing timeline (how stale leaders are neutralized). If you can redraw and narrate all five, you can explain Raft end to end. The two most important to burn into memory are the previous-term hazard (§6.4), because it is the subtlest point and the one most likely to trip you up, and the fencing timeline (§6.5), because it is the clearest illustration of why terms make split-brain impossible. Together they cover Raft's two hardest ideas: safe commitment across term boundaries, and safe leadership under partition.

A meta-observation about all these diagrams: notice how *term comparisons* appear in nearly every one. Winning an election, accepting an AppendEntries, fencing an old leader, deciding whether to grant a vote — all reduce to comparing terms. This is not coincidence; the term is Raft's organizing device, and "compare terms and act accordingly" is the algorithm's most repeated operation. If you find yourself unsure what a Raft server should do in some situation, the first question is almost always "what does the term comparison say?" — and the answer usually follows immediately from the universal rule (higher term wins; step down if you see one; reject if the sender's is older).

## 7. Code snippet

The runnable example below distills Raft's core into a single, deterministic, single-process program you can run in seconds. Like the Paxos example, it strips away networking and persistence to expose the safety-critical decisions — term comparisons, the election restriction, the consistency check — unobstructed by the machinery a production system needs.

The complete, runnable example below is a **deterministic single-process simulation of Raft's core** — three servers with logs, running an election and a replication round with the safety checks. It follows the AGENTS.md preference for deterministic, race-free simulation so the behavior is reproducible.

```go
package main

import "fmt"

type Entry struct {
	Term int
	Cmd  string
}

type Server struct {
	id          int
	currentTerm int
	votedFor    int
	log         []Entry // index 0 is a dummy sentinel {Term:0}
	commitIndex int
	state       string // "F", "C", "L"
}

func newServer(id int) *Server {
	return &Server{id: id, votedFor: -1, log: []Entry{{Term: 0}}, state: "F"}
}

func (s *Server) lastIndex() int { return len(s.log) - 1 }
func (s *Server) lastTerm() int  { return s.log[s.lastIndex()].Term }

// upToDate implements the election restriction comparison.
func (s *Server) upToDate(candTerm, candIdx int) bool {
	if candTerm != s.lastTerm() {
		return candTerm > s.lastTerm()
	}
	return candIdx >= s.lastIndex()
}

// requestVote: grant iff term ok, not voted, and candidate up-to-date.
func (s *Server) requestVote(term, candID, candLastTerm, candLastIdx int) bool {
	if term > s.currentTerm {
		s.currentTerm = term
		s.votedFor = -1
		s.state = "F"
	}
	if term < s.currentTerm {
		return false
	}
	votable := s.votedFor == -1 || s.votedFor == candID
	if votable && s.upToDate(candLastTerm, candLastIdx) {
		s.votedFor = candID
		return true // (would persist before replying in real code)
	}
	return false
}

// appendEntries: consistency check + append/truncate + commit advance.
func (s *Server) appendEntries(term, prevIdx, prevTerm int, entries []Entry, leaderCommit int) bool {
	if term < s.currentTerm {
		return false
	}
	if term > s.currentTerm {
		s.currentTerm = term
		s.votedFor = -1
	}
	s.state = "F"
	if prevIdx > s.lastIndex() || s.log[prevIdx].Term != prevTerm {
		return false // consistency check failed
	}
	// Append, truncating conflicts.
	for i, e := range entries {
		idx := prevIdx + 1 + i
		if idx <= s.lastIndex() && s.log[idx].Term != e.Term {
			s.log = s.log[:idx]
		}
		if idx > s.lastIndex() {
			s.log = append(s.log, e)
		}
	}
	if leaderCommit > s.commitIndex {
		s.commitIndex = min(leaderCommit, s.lastIndex())
	}
	return true
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}

func majority(n int) int { return n/2 + 1 }

func main() {
	servers := []*Server{newServer(0), newServer(1), newServer(2)}

	// --- S0 runs an election for term 1 ---
	cand := servers[0]
	cand.currentTerm++       // term 1
	cand.state = "C"
	cand.votedFor = cand.id  // vote self
	votes := 1
	for _, s := range servers[1:] {
		if s.requestVote(cand.currentTerm, cand.id, cand.lastTerm(), cand.lastIndex()) {
			votes++
		}
	}
	if votes >= majority(len(servers)) {
		cand.state = "L"
		fmt.Printf("S%d became LEADER for term %d with %d/%d votes\n",
			cand.id, cand.currentTerm, votes, len(servers))
	}

	// --- Leader replicates a command ---
	leader := cand
	leader.log = append(leader.log, Entry{Term: leader.currentTerm, Cmd: "x=1"})
	acks := 1 // leader has it
	for _, s := range servers[1:] {
		ok := s.appendEntries(leader.currentTerm, leader.lastIndex()-1,
			leader.log[leader.lastIndex()-1].Term,
			[]Entry{{Term: leader.currentTerm, Cmd: "x=1"}}, 0)
		if ok {
			acks++
		}
	}
	if acks >= majority(len(servers)) {
		leader.commitIndex = leader.lastIndex()
		fmt.Printf("Entry %q COMMITTED (acks=%d/%d, commitIndex=%d)\n",
			"x=1", acks, len(servers), leader.commitIndex)
	}

	// Verify all logs agree.
	for _, s := range servers {
		fmt.Printf("S%d log=%v commit=%d\n", s.id, s.log, s.commitIndex)
	}
}
```

Running this shows S0 winning an election (a majority of up-to-date votes), then replicating and committing an entry once a majority acks. The final lines confirm all servers' logs agree. This is Raft's core loop — election then replication then commit — in a single runnable program. The safety checks (term comparison, election restriction via `upToDate`, consistency check via `prevTerm`) are all present. Extend it by giving a follower a divergent log and watching the consistency check reject then repair, or by running two candidates and confirming only one wins per term (Election Safety).

---

The example above, like the Paxos one, strips away networking, persistence, and true concurrency to expose the *safety-critical logic* — term comparisons, the election restriction (`upToDate`), and the consistency check (`prevTerm`). A production Raft adds: real RPCs with timeouts and `context` cancellation; persistence-before-reply of currentTerm/votedFor/log; the randomized election-timer loop; snapshots; membership change; and linearizable-read handling. But the *core decisions* — who may win an election, whether an AppendEntries is accepted, when an entry commits — are exactly what this code shows. Stripping the incidental complexity lets the essential logic stand out, which is the point of a teaching example.

The most instructive modifications, as with the Paxos example, involve *adversity*. Give a follower a divergent log and watch the consistency check reject then the nextIndex back-off repair it. Run two candidates in the same term and confirm only one can win (Election Safety, because each server votes once). Construct the §6.4 previous-term scenario and watch — with the current-term commit rule *removed* — a committed entry get lost, then add the rule back and watch it survive. These hands-on experiments convert the abstract safety properties into things you have *seen* happen (or *seen prevented*), which is far more convincing than any prose.

## 7b. Worked example (trace, step by step)

Hand-tracing a leader failover with log repair is the single most illuminating exercise for Raft's safety, because it shows the election restriction and quorum intersection *cooperating* to preserve committed entries across a leader change. Work it with pen and paper, tracking each server's log and term at every step.

Let us hand-trace a leader failover with log repair, the scenario that most illuminates Raft's safety. Setup: 5 servers S1–S5 (majority = 3). We track each server's log (as a list of terms per index) and current term.

**Initial state.** S1 is leader in term 2. Logs (showing term per index): S1=[1,1,2], S2=[1,1,2], S3=[1,1], S4=[1], S5=[1]. So index 3 (term 2) is on S1 and S2 only — a minority; it is *not* yet committed. Indices 1 and 2 (term 1) are on a majority and committed.

**Step 1 — S1 crashes.** The leader S1 fails. Its index-3 entry (term 2) was on only S1 and S2 — a minority — so it is uncommitted. Whether it survives depends on what happens next.

**Step 2 — Election in term 3.** S3's election timer fires first. S3 becomes candidate, term 3, votes for itself, and sends RequestVote(term=3, lastLogIndex=2, lastLogTerm=1) to all. Now the election restriction bites. S2 has log [1,1,2] — its last entry is term 2, which is *more* up-to-date than S3's last entry (term 1). So **S2 refuses to vote for S3** (S3's log is not up-to-date enough). S4 and S5 have logs [1] — less up-to-date than S3 — so they *grant* votes. S3 gets votes from S3, S4, S5 = 3/5 = majority. S3 becomes leader in term 3.

**Step 3 — What happened to S1's index-3 entry?** S3's log is [1,1] — it does *not* have the term-2 entry at index 3. Since that entry was never committed (only on a minority), it is legitimately allowed to be lost. This is correct: an *uncommitted* entry can be discarded on leader change. Had it been committed (on a majority), the election restriction would have prevented S3 from winning (a majority would have refused, as S2 did).

**Step 4 — S3 replicates and repairs.** S3, now leader in term 3, appends a new entry at index 3 (term 3) — say command "k=9". It sends AppendEntries to followers. To S2 (log [1,1,2]), it sends prevLogIndex=2, prevLogTerm=1, entries=[3:term3]. S2's log[2] is term 1 (matches prevLogTerm), so the consistency check passes; S2 sees its existing index-3 entry (term 2) conflicts with the new one (term 3), *truncates* it, and appends the term-3 entry. S2's log becomes [1,1,3]. The old term-2 entry is gone — correctly, since it was never committed.

**Step 5 — Commit in term 3.** S3 replicates the index-3 (term-3) entry to a majority (S3, S2, S4, say). Since this entry is from S3's *current* term (3), S3 may commit it by replica-count (the §1.7 rule permits current-term commits). Index 3 (term 3, "k=9") is now committed. Every server applies it in order.

**Step 6 — Safety check.** All servers now agree: index 1 (term 1), index 2 (term 1), index 3 (term 3). The uncommitted term-2 entry from the failed leader S1 was safely discarded; the new leader's term-3 entry was committed. No committed entry was ever lost (indices 1 and 2 survived; index 3's term-2 entry was never committed). Leader Completeness held: the new leader S3 had all *committed* entries (indices 1, 2) — it was allowed to win precisely because it did.

```
Trace summary (log = terms per index; ✓ = committed):

  Initial (term 2, S1 leader):
    S1[1✓,1✓,2]  S2[1✓,1✓,2]  S3[1✓,1✓]  S4[1✓]  S5[1✓]
    (index 3 term-2 on minority → uncommitted)

  S1 crashes. Election term 3:
    S3 candidate; S2 REFUSES (S2's log more up-to-date); S4,S5 grant
    → S3 wins with {S3,S4,S5} = 3/5

  S3 leader term 3: appends [3:k=9], replicates:
    S2 truncates its term-2 idx3, adopts term-3 entry
    → majority has idx3 term-3 → COMMIT (current term, §1.7 ok)

  Final: all logs [1✓,1✓,3✓]. Uncommitted term-2 entry discarded safely.
```

**The counterfactual.** Suppose the term-2 entry at index 3 had been *committed* (on a majority, say S1,S2,S3). Then in step 2, S3's log would *have* that entry, so S3 would be up-to-date and could win — and would preserve the entry. And if S3 somehow lacked it, it could not have won: a majority (3 of the servers holding the committed entry) would refuse to vote for a candidate lacking it, per the election restriction. Either way, a *committed* entry is never lost. The trace shows the mechanism: quorum intersection between the committing majority and the voting majority forces any winner to have all committed entries. This is Leader Completeness in action, and it is the exact analog of Paxos's adopt-highest guarantee, achieved via the election restriction rather than value adoption.

---

## 7c. Real-world case studies

The case studies below show Raft in production at every scale — from the single etcd cluster behind a Kubernetes deployment, to the thousands of Raft groups inside a distributed SQL database, to Kafka bringing consensus in-house, to the teaching labs that have collectively hardened the community's understanding. Read them as evidence that Raft's understandability goal translated into real adoption: teams chose Raft precisely because they could implement, operate, and reason about it, and the result is that Raft now underpins a large fraction of cloud-native infrastructure.

### 7c.1 etcd — Raft behind Kubernetes

**etcd** is the canonical production Raft system: a strongly-consistent key-value store that holds *all* of a Kubernetes cluster's state — every pod, service, config map, secret, and node registration. When you `kubectl apply`, you are writing to a Raft-replicated log in etcd; when the scheduler places a pod, it agrees on the placement via etcd. etcd's design choices illustrate real-world Raft: it runs typically 3 or 5 nodes, uses leader leases for fast linearizable reads (the read-index/lease technique of §5.10), supports snapshots for log compaction, and exposes *leases* (auto-expiring keys) and *watches* (change notifications) as primitives built atop the Raft log — primitives we will see used for leader election and locks in the next files. etcd's ubiquity makes it perhaps the most operationally-scrutinized Raft implementation in existence, and its documented failure modes (slow-disk-induced leader churn, quorum loss from placing too many nodes in one failure domain) are textbook illustrations of the pitfalls in §8.

etcd's operational story also teaches a hard lesson about *disk latency and leadership stability*. Because Raft requires persist-before-reply, a slow disk directly delays a leader's ability to acknowledge and heartbeat, which can cause the leader to be wrongly suspected and deposed — an election storm triggered not by any network problem but by slow local storage. etcd's documentation explicitly warns to run it on fast disks (SSDs) and to monitor fsync latency, because the broadcastTime ≪ electionTimeout inequality (§5.9) is violated when disk syncs are slow. This is a beautiful real-world manifestation of the theory: the partial-synchrony assumption that Raft's liveness depends on is violated not by the network but by storage, and the symptom is exactly the leader churn the theory predicts. Operators who understand this reach for "check the disk" as a first response to etcd election instability, rather than blaming the network.

### 7c.2 CockroachDB / TiDB — sharded Raft at scale

etcd's role as *the* Kubernetes datastore also makes it a cautionary tale about operational blast radius, echoing the Chubby lesson from file 02. Because *everything* in a Kubernetes cluster's state lives in etcd, an etcd outage or slowdown degrades or halts the entire cluster's control plane — pods can't be scheduled, config can't change, the API server can't serve reads. This makes etcd's availability and performance disproportionately critical, which is why Kubernetes operators treat etcd tuning (fast disks, appropriate cluster size, careful backup) as a top priority. The lesson generalizes: a consensus-backed source of truth becomes so central that its blast radius is enormous, and its operational care must be correspondingly serious. The very usefulness of a reliable coordination store makes it a critical dependency whose failure cascades — a recurring theme with Chubby, ZooKeeper, and etcd alike, and one to weigh when deciding how much of your system's state to centralize in a single consensus group.

**CockroachDB** and **TiDB** are distributed SQL databases that scale by sharding data into many small ranges, *each* replicated by its own independent Raft group. A single cluster may run *thousands* of Raft groups simultaneously, each managing one key range's replicated log. This is the horizontal-scaling pattern from file 02's Spanner case study, applied with Raft instead of Paxos: one Raft group has a throughput ceiling, so you run many in parallel, and cross-range transactions use two-phase commit *over* the Raft groups. These systems illustrate that Raft, like Paxos, is a *per-shard replication primitive* composed at scale, not a single cluster-wide instance. They also stress-test Raft heavily — CockroachDB's engineers have written extensively about Raft edge cases (joint-consensus reconfiguration, snapshot interactions, the previous-term commit rule) they had to get exactly right, reinforcing that even understandable Raft demands care at scale.

The sharded-Raft architecture of CockroachDB and TiDB also introduces a fascinating operational concept: *the Raft group is the unit of both replication and load*. Because each range's Raft group has its own leader, and leaders bear extra work (they drive replication and often serve reads), a cluster must *balance leaders* across nodes — if too many range leaders land on one node, that node becomes a hotspot. These systems therefore include *leadership balancing* mechanisms that transfer Raft leadership between replicas to spread load, using a *leadership transfer* extension to Raft (the current leader tells a chosen follower to start an election immediately, with the leader stepping down, so the transfer is fast and controlled rather than waiting for a timeout). This is a real-world Raft extension born of the sharded architecture — a reminder that production systems layer significant machinery (leadership transfer, load balancing, range splitting/merging) atop the core algorithm to make thousands of Raft groups manageable.

### 7c.3 Kafka KRaft — replacing ZooKeeper with Raft

**Apache Kafka** historically depended on **ZooKeeper** (a separate Zab-based consensus system) for controller election and metadata. Kafka's **KRaft** mode replaces this with a Raft-based metadata log *internal* to Kafka, eliminating the ZooKeeper dependency. This case study illustrates the file-02 theme of "deciding where consensus lives": running Kafka on ZooKeeper meant operating *two* consensus systems (Zab in ZooKeeper plus Kafka's own replication), with their combined operational and failure complexity. KRaft consolidates metadata consensus into Kafka's own Raft implementation, simplifying operations and improving metadata scalability. The migration also demonstrates Raft's understandability advantage in practice: Kafka's team chose to *implement Raft themselves* for this critical path, a decision that would have been far riskier with Paxos. That a project would take on implementing consensus in-house, and choose Raft to do it, is strong evidence of Raft's implementability edge.

### 7c.3a Jepsen — adversarial testing of Raft systems

The **Jepsen** project (Kyle Kingsbury) has become the industry's most respected independent tester of distributed-system consistency, and its analyses of Raft-based systems (etcd, Consul, and many others) constitute a valuable body of "how Raft implementations actually fail in the wild." Jepsen subjects systems to partitions, clock skew, process pauses, and message manipulation while checking whether the claimed consistency (usually linearizability) actually holds. Its findings repeatedly surface the exact pitfalls this file catalogs: stale reads from ex-leaders (missing read-index/lease), lost writes from premature acknowledgment, and linearizability violations from subtle commit-rule bugs. The Jepsen reports are worth reading because they show, with concrete reproductions, that even well-regarded Raft implementations ship consistency bugs — reinforcing both that consensus is subtle and that rigorous, adversarial testing (the AGENTS.md philosophy) is essential. Jepsen's existence and influence is also a testament to how seriously the industry now takes consensus correctness, a maturity that Raft's understandability helped enable by making the algorithms discussable and testable.

### 7c.4 The MIT 6.824 labs — Raft as a teaching benchmark

The final case study is unusual — not a production system but a *teaching* phenomenon — yet it may be the strongest evidence for Raft's central claim. An algorithm that can be assigned as a course project, implemented by thousands of students, and tested against adversarial fault injection is an algorithm whose understandability goal has demonstrably succeeded, because Paxos was never teachable at that scale. A different kind of "case study": Raft has become the standard *teaching* implementation in distributed-systems courses, most famously MIT's 6.824. Thousands of students implement Raft from the paper (election, replication, persistence, snapshots) and test it against an adversarial test suite that injects partitions, crashes, and message reordering. This mass implementation experience is itself a real-world validation: it has surfaced and documented countless subtle bugs (the previous-term commit rule, election-restriction edge cases, persistence-ordering races), building a large body of shared knowledge about *how Raft implementations actually fail*. The very fact that Raft is teachable enough to be a standard course assignment — where Paxos was not — is the clearest possible demonstration of its understandability goal succeeding. The lab experience also drives home the AGENTS.md lesson: test with deterministic fault injection, because the bugs only appear under specific adversarial interleavings that ordinary testing never hits.

---

## 8. Common pitfalls & gotchas

The pitfalls below draw heavily on the collective experience of the thousands who have implemented Raft (notably via the MIT 6.824 labs) and the teams operating it in production. What is striking is how many are *not* about the core algorithm being wrong, but about subtle *implementation* details (truncate-only-on-conflict, persist-before-reply, stale-reply checks) and *operational* choices (timeout tuning, cluster sizing, read handling). This reflects a deeper truth: Raft's core is understandable, but a *correct, production-grade* Raft still requires getting many details exactly right. The pitfalls are your checklist — for each, whether implementing or operating, ask "does my system avoid this?" The subtlest and most dangerous is the previous-term commit rule (#1); the most common operational one is timeout misconfiguration causing election storms (#4, #5).

The mistakes below are ordered from most common to most subtle. Most produce *silent safety violations* or *liveness stalls* rather than clean errors. Several are unique to Raft's specifics (the previous-term commit rule, election-restriction edge cases); others are the universal consensus pitfalls (durable state, even cluster sizes) seen throughout Phase 4.

1. **Committing previous-term entries by replica-count (§1.7).** The subtlest and most dangerous Raft bug. A leader must only *directly* commit entries from its *current* term; previous-term entries commit indirectly, beneath a current-term committed entry. Counting replicas to commit an old-term entry can lose it to a future leader that lacks it. Enforce the `log[n].Term == currentTerm` check in commit-index advancement.

2. **Not persisting currentTerm/votedFor/log before replying.** A server that grants a vote or appends entries and then crashes before persisting can, after restart, vote twice in a term (breaking Election Safety) or lose committed entries. Persist *before* every reply — non-negotiable.

3. **Getting the election restriction comparison wrong.** The up-to-date check compares (lastLogTerm, lastLogIndex): higher term wins; equal term, longer log wins. Reversing the comparison, or comparing only index, lets a candidate lacking committed entries win — breaking Leader Completeness.

4. **Insufficient randomization in election timeouts.** If timeouts are not randomized (or the range is too narrow), followers time out together, split the vote repeatedly, and the cluster can stay leaderless (election storm). Use a wide random range (e.g., 150–300 ms) well above network RTT.

5. **Heartbeat interval too close to election timeout.** If heartbeats don't reliably arrive before followers' election timeouts, followers spuriously start elections, deposing a healthy leader. Keep the heartbeat interval comfortably below the election timeout (often 1/10th).

6. **Even-sized clusters.** As always, even sizes waste a node and worsen split votes without adding fault tolerance. Use odd sizes (3, 5, 7).

7. **Non-deterministic state machines.** If command handlers read the wall clock, use randomness, or iterate maps nondeterministically, replicas applying the identical log diverge. Thread all nondeterministic inputs through the log; keep handlers pure.

8. **Applying entries before they are committed.** Applying an uncommitted entry to the state machine (or replying to a client before commit) can expose a value that is later rolled back on leader change. Apply only committed entries, and reply to clients only after commit.

9. **Serving stale reads from a deposed leader.** A partitioned ex-leader may still think it leads and serve old data. Use read-index (confirm leadership via a heartbeat round) or a properly-bounded leader lease for linearizable reads.

10. **Mis-implementing membership change.** Naive config swaps can create two disjoint majorities (split-brain). Use joint consensus or single-server changes, and never change membership out-of-band.

11. **Forgetting to reset the election timer on valid leader contact.** A follower must reset its election timer on *every* valid AppendEntries (including heartbeats) and on granting a vote; forgetting this causes spurious elections that depose healthy leaders.

12. **nextIndex/matchIndex confusion after election.** A new leader must reinitialize nextIndex (optimistically to lastLogIndex+1) and matchIndex (to 0) for all followers; using stale values from a previous term causes incorrect replication and commit decisions.

13. **Snapshot/consistency-check interaction bugs.** After installing a snapshot, the last-included-index/term must be tracked so the AppendEntries consistency check still works at the log's new base. Getting this wrong breaks Log Matching at the snapshot boundary.

14. **Placing a quorum in one failure domain.** If a majority of Raft nodes share a rack/zone, losing that domain halts the cluster despite a "majority of machines" being nominally alive. Spread voters across failure domains.

15. **Blocking on slow followers.** A leader must commit on a *majority*, not wait for all followers; blocking on the slowest follower ties latency and liveness to it, defeating fault tolerance. Proceed on the first majority of acks.

---

## 9. Best practices & when to use vs. not

The overriding best practice, stated once and emphatically: for production, use a mature Raft-based service (etcd, Consul) or a battle-tested Raft library, not a from-scratch implementation. Raft is understandable enough that implementing it is a valuable *learning* exercise, and the barrier to a *working* implementation is far lower than for Paxos — but the gap between "passes my tests" and "production-hardened" (snapshots, membership change, linearizable reads, extensive adversarial fault testing, performance tuning) remains substantial, as the Jepsen findings on even well-regarded implementations attest. The mature posture is "understand Raft deeply enough to implement it, deploy someone else's hardened implementation" — the same stance recommended for Paxos, and for the same reason: consensus bugs are silent and catastrophic, and the tested implementations have absorbed years of scrutiny yours has not.

Good Raft practice is about *using a mature implementation*, *tuning timeouts sensibly*, and *respecting the durable-state and commit-rule disciplines*. The guidance below distills the file.

As with all consensus, the discipline of *using it surgically* applies. Route only the must-be-strongly-consistent state (leadership, configuration, small metadata, sequence allocation) through Raft, and keep bulk, high-volume data on cheaper paths fenced by Raft-managed epochs (terms). A design that puts every write through a single Raft group will be correct but bottlenecked by that group's single-leader throughput ceiling; the horizontal-scaling answer (sharded Raft groups, per the CockroachDB case study) is what unlocks scale. The art, as in the Paxos file, is drawing the line precisely between what needs Raft's strong consistency and what can use something cheaper — a judgment that flows directly from understanding both what Raft provides (linearizable, fault-tolerant agreement) and what it costs (leader-round-trip latency, single-group throughput limits, failover pauses).

### 9.1 Use Raft when...
- You need a replicated log / replicated state machine with strong consistency
- You need safe, automatic leader election and failover (no split-brain)
- You need linearizable operations surviving minority failure and partitions
- You want the same guarantees as Paxos with a more implementable design
- You are building or operating cloud-native infrastructure (etcd-style coordination)

A useful reframing for the use/don't-use decision, borrowed from the Paxos file: ask "how expensive is disagreement here?" If two nodes holding different values, or two leaders acting at once, would corrupt data or violate a critical invariant, the cost of disagreement is high and Raft (or a Raft-based service) is warranted. If disagreement is cheap to reconcile — eventual convergence via CRDTs or last-writer-wins is acceptable — then Raft's coordination cost and failover pauses are unjustified overhead. Framing the decision around the *business cost of disagreement* rather than an abstract preference for "strong consistency" clarifies borderline cases and prevents both under-using Raft (and suffering split-brain) and over-using it (and suffering poor performance for consistency you did not need).

### 9.2 Prefer an alternative when...
- **You just need coordination** — use etcd or Consul (which *are* Raft, packaged); don't implement Raft
- **Eventual consistency suffices** — use CRDTs/Dynamo-style replication; Raft's cost and failover gaps are unjustified
- **You cannot tolerate any write pause on leader failure** — consider leaderless designs (EPaxos, or AP stores), accepting their tradeoffs
- **The data is high-volume with no ordering need** — keep it off the Raft path; use Raft only for metadata/leadership
- **You need geo-distributed low-latency writes from many regions** — a single leader's location caps write latency; consider multi-leader or leaderless designs

A subtle "when to use vs. not" consideration is *geographic distribution*. Raft's single leader means every write must reach a majority, and if the cluster spans continents, that majority round-trip pays the speed of light — writes from a region far from the leader (and the quorum) can be slow. For globally-distributed, low-latency-write workloads, a single-leader Raft group is often the wrong choice; alternatives include placing the leader and quorum near the write-heavy region (accepting slow writes elsewhere), sharding so each region's data has a local leader, or using leaderless/multi-leader designs that accept weaker consistency. Understanding that "one leader ⟹ writes bounded by round-trip to the quorum" is essential for geo-distributed design: Raft excels within a region or across nearby zones, but a single Raft group spanning the globe will have write latency dominated by inter-region distance. This is why systems like Spanner and CockroachDB shard into many geographically-placed Raft/Paxos groups rather than running one giant global group.

### 9.3 Tips
- **Do not implement Raft yourself for production** unless you have strong reasons and rigorous testing; use etcd, or a mature Raft library (e.g., HashiCorp raft, etcd/raft, Dragonboat).
- **Persist currentTerm, votedFor, and log before replying** to any RPC — the crash-recovery safety foundation.
- **Enforce the previous-term commit rule** (`log[n].Term == currentTerm` when advancing commitIndex); append a no-op on election to close the previous-term gap quickly.
- **Randomize election timeouts** over a wide range above network RTT; keep the heartbeat interval well below the election timeout.
- **Use odd cluster sizes** (3, 5, 7) and spread voters across failure domains.
- **Serve linearizable reads via read-index or a bounded leader lease**, never from an arbitrary or possibly-deposed leader.
- **Batch and pipeline AppendEntries** to amortize round-trip latency; commit on a majority, never wait for all.
- **Use single-server membership changes** (or joint consensus) — never swap configs out-of-band.
- **Snapshot to bound the log**, tracking last-included-index/term for the consistency check.
- **Test with deterministic fault injection** (partitions, crashes, reordering) and run under `-race`; consider a TLA+ spec for critical implementations.

### 9.4a Tuning the timeouts

The most common operational task with Raft is tuning the election timeout and heartbeat interval, and it deserves explicit guidance. Start from the inequality `broadcastTime ≪ electionTimeout ≪ MTBF`. Measure your actual broadcastTime (the time to persist an entry and get a majority of acks) under load — it is often dominated by disk fsync latency, so fast storage matters enormously. Set the heartbeat interval to comfortably exceed broadcastTime but be well below the election timeout (a common ratio is heartbeat = electionTimeout/10). Set the election timeout to a randomized range whose *minimum* is several times the heartbeat interval (so a couple of missed heartbeats don't trigger an election) and whose *width* (max − min) is large enough that simultaneous timeouts are unlikely (the width should exceed broadcastTime, so a candidate can win before another times out). Typical starting points: heartbeat 50 ms, election timeout 500–1000 ms, but *measure and adjust* for your environment. Under geo-distribution, all these values grow with inter-region latency, and single-region-leader designs become preferable to avoid cross-region election traffic.

### 9.5 Reading the numbers back

The health of a running Raft cluster is readable from a few metrics. *Leader changes per hour*: should be near zero in steady state; spikes indicate election instability (tune timeouts, check disk/network). *Proposal/apply latency*: reveals the quorum round-trip cost and slow followers. *Log-replication lag per follower*: a follower falling far behind risks needing a snapshot and, if it becomes a survivor, slow catch-up. *Uncommitted-entry backlog*: growing backlog means the leader can't reach a majority (partial partition or overload). *Snapshot frequency and size*: too-frequent or too-large snapshots indicate compaction tuning issues. Reading these turns the cluster from a black box into an observable system, and — crucially — lets you catch drift out of the partial-synchrony regime (rising leader churn, growing backlog) *before* it becomes an outage. The single most predictive early warning is leader-change frequency: a healthy Raft cluster changes leaders rarely, and a sudden increase almost always precedes trouble.

### 9.4 A decision checklist
Before choosing Raft, ask: (1) *Do I need strong consistency, or would eventual do?* (2) *Can I use etcd/Consul instead of implementing anything?* (3) *Can I tolerate a brief write pause on leader failover?* (4) *If implementing, do I have the testing rigor (fault injection, ideally formal methods)?* (5) *Have I designed persistence, the commit rule, reads, and membership change explicitly?* Honest answers usually point toward using a mature Raft-based service rather than implementing your own — which is almost always the right call, as with Paxos.

---

## 10. Glossary

Raft's vocabulary is refreshingly concrete and shared across implementations, which is part of its value — engineers can discuss "the term," "the leader," "AppendEntries," and "the commit index" and mean precisely the same things.

The terms below recur throughout Raft's paper, its implementations, and the operational discussions of Raft-based systems. As with the earlier files, aim to attach each to a concrete picture from this file — "term" as the fencing timeline of §6.5, "election restriction" as the up-to-date check of §5.2, "previous-term commit rule" as the hazard diagram of §6.4. Many of these terms are shared, sometimes under different names, with Paxos and the coordination services ahead; the cross-protocol map in §16 makes the translations explicit.

| Term | Definition |
|---|---|
| **Raft** | An understandable consensus algorithm for a replicated log with a strong leader |
| **Term** | Raft's logical clock; a numbered period with ≤1 leader; the fencing epoch |
| **Follower / Candidate / Leader** | The three server states |
| **Election timeout** | Randomized interval after which a follower starts an election |
| **Heartbeat** | Empty AppendEntries a leader sends to suppress elections |
| **RequestVote** | RPC a candidate sends to solicit votes (≈ Paxos Phase 1) |
| **AppendEntries** | RPC a leader sends to replicate entries / heartbeat (≈ Paxos Phase 2) |
| **Election restriction** | A candidate must be at least as up-to-date as voters to win |
| **Log Matching Property** | Same (index, term) ⇒ identical log prefixes |
| **Leader Completeness** | A leader has all entries committed in prior terms |
| **State Machine Safety** | No two servers apply a different command at the same index |
| **Commit index** | Highest log index known committed (on a majority) |
| **Consistency check** | AppendEntries requires matching entry at prevLogIndex/prevLogTerm |
| **Previous-term commit rule** | A leader may only directly commit current-term entries |
| **nextIndex / matchIndex** | Leader's per-follower replication bookkeeping |
| **Joint consensus** | Reconfiguration via an intermediate C_old,new requiring both majorities |
| **Single-server change** | Simpler reconfiguration adding/removing one server at a time |
| **Snapshot / InstallSnapshot** | Log compaction: capture state, discard old entries; RPC to catch up laggards |
| **Read-index** | Confirming leadership via a heartbeat round before serving a linearizable read |
| **Leader lease** | Time-bounded leadership grant enabling fast reads (with a clock assumption) |
| **currentTerm / votedFor** | Persistent state preventing stale-term action and double voting |
| **Split vote** | An election where no candidate gets a majority; resolved by randomized retry |
| **No-op entry** | A current-term entry a new leader appends to indirectly commit prior-term entries |

---

One more glossary-adjacent clarification, because it unifies much of the file: the relationship between the *commit index*, *last applied*, and *state machine*. The commit index is the highest log entry the cluster has agreed is durable (on a majority, respecting the current-term rule). Last applied is how far *this server* has fed the log into its state machine. The gap between them is entries that are committed but not yet applied — a transient backlog the server works through in order. The state machine is the actual application state (a key-value store, say) produced by applying the log. The chain is: consensus determines the log and the commit index; each server applies committed entries in order to advance last applied; the state machine reflects all applied entries. Every server, applying the same committed log in the same order deterministically, reaches the same state machine — which is the entire point. Keeping these three concepts distinct (agreed-durable, locally-applied, resulting-state) prevents a lot of confusion when reasoning about what a client read will see.

There is also a subtle timing relationship worth stating: a leader applies and replies to a client only *after* commit, but a follower applies whenever it learns (via `leaderCommit`) that entries are committed. So the leader is always at least as advanced as any follower in applying committed entries, but followers eventually catch up. A client reading from the leader sees all its committed writes; a client reading from a follower might see slightly stale (but never *wrong*) state — the follower is behind, not divergent. This is why linearizable reads must go through the leader (or a lease-holding leader), and why reading from followers gives only "eventually consistent" or "bounded staleness" guarantees. The distinction between "stale" (behind but consistent) and "wrong" (divergent) is crucial: Raft followers are only ever the former, never the latter.

The resources below range from the exceptionally-readable original paper to production implementations and adversarial testing reports. Pick according to your goal, guided by the notes that follow — and, uniquely for Raft, seriously consider *implementing it* (via the MIT labs) as the deepest form of study.

## 11. Further reading

- **Ongaro & Ousterhout (2014), *In Search of an Understandable Consensus Algorithm (Extended Version)*** — The Raft paper; exceptionally readable. Read the extended version for the safety proofs and membership change.
- **Ongaro (2014), *Consensus: Bridging Theory and Practice* (PhD dissertation)** — The definitive, complete treatment: membership change, snapshots, client interaction, linearizable reads.
- **The Raft website (raft.github.io)** — Interactive visualizations, an animated Raft, and a curated list of implementations. The visualization is the fastest way to build intuition.
- **Howard & Mortier (2020), *Paxos vs Raft: Have we reached consensus on distributed consensus?*** — A careful comparison showing how close the two really are.
- **Chandra, Griesemer & Redman (2007), *Paxos Made Live*** — Read to appreciate the implementation difficulties Raft set out to reduce.
- **etcd/raft and HashiCorp raft source code** — Production Raft implementations worth studying for the engineering beyond the paper.
- **MIT 6.824 Distributed Systems labs** — The standard hands-on Raft implementation exercise, with an adversarial test suite.
- **Jepsen analyses (jepsen.io)** — Real-world consistency testing of Raft-based systems (etcd, others); illuminating on how implementations actually fail.
- **Kleppmann, *Designing Data-Intensive Applications*, Ch. 9** — Practitioner context for Raft and consensus.

Read the Raft paper first (it is genuinely readable), then watch the raft.github.io visualization to cement the election and replication dynamics, then Ongaro's dissertation for the full production picture. The MIT labs are the best way to *truly* learn Raft — implementing it against adversarial tests teaches what no reading can.

A specific recommendation on *how* to read the Raft paper, since it is unusually accessible for a systems paper. Read §5 (the algorithm) closely, keeping the condensed "State/RPC/Rules" figure (Figure 2 in the paper) beside you — that figure is a complete, precise specification, and every implementation detail traces back to it. Pay special attention to §5.4.2 (the previous-term commit rule) and §5.4.1 (the election restriction), the two subtlest points, which this file's §1.6–1.7 and §6.4 elaborate. Then read the safety-argument section to see how the five properties combine. The paper's readability is itself a demonstration of the understandability thesis — you can absorb the whole algorithm from one careful reading, which is emphatically not true of the Paxos papers. That very readability is part of what this file has tried to preserve and extend.

The raft.github.io visualization deserves a special mention as a learning tool. It animates a live Raft cluster where you can crash nodes, partition the network, and watch elections and replication unfold in real time. Seeing the randomized timers fire, a candidate collect votes, a leader replicate entries, and a partitioned old leader get fenced when the partition heals makes the dynamics *tangible* in a way static diagrams cannot. Spend twenty minutes with it, deliberately triggering split votes, partitions, and leader crashes, and the abstract mechanisms of this file will become concrete, watchable behaviors. It is the single fastest way to build election-and-replication intuition.

---

## 12. Test your understanding

Work these before peeking. A study strategy specific to Raft: most correctness questions reduce to one of two moves. Either identify which of the *five safety properties* is at stake and recall which mechanism enforces it, or reason about *quorum intersection* between the committing majority and the voting majority (the argument behind Leader Completeness). If a question stumps you, ask "which safety property does this threaten?" and "do the relevant majorities overlap?" — those two questions dissolve most Raft puzzles, because Raft's entire safety story is the five properties plus quorum overlap. The applied questions especially reward tracing on paper, tracking each server's log and term as events unfold, exactly as in the §7b worked example.

Work these before peeking. Most can be answered by returning to the five safety properties and asking which mechanism enforces the relevant one, or by reasoning about quorum intersection between the committing and voting majorities.

### Conceptual questions

Resist peeking at answers before committing to your own — the struggle to articulate an answer is where understanding solidifies, and Raft in particular rewards reasoning from first principles (the five properties and quorum intersection) rather than recall.

The conceptual questions probe *why* Raft's mechanisms are necessary, not just *what* they are. For each, try to derive the answer from the five safety properties and quorum intersection before reading the provided answer — the ability to derive rather than recall is the mark of real understanding. Several questions turn on the same core insight (quorum overlap between committing and voting majorities), so if you grasp that one argument deeply, many of these become straightforward applications of it.

1. Why does the election restriction guarantee a new leader has all committed entries?

<details><summary>Answer</summary>
A committed entry is on a majority. A candidate needs votes from a majority to win. Any two majorities intersect (quorum intersection), so the candidate's voting majority includes a server holding the committed entry. That server only votes for the candidate if the candidate's log is at least as up-to-date as its own — which, since it holds the committed entry, forces the candidate to hold that entry (or a later superseding one) too. Therefore any winner has all committed entries — the Leader Completeness Property. Note the elegance: Raft achieves this not by having the new leader *copy* committed entries from others (as Paxos's adopt-highest does) but by *refusing to elect* a leader that lacks them. The safety is enforced at election time, front-loaded into the vote, which is arguably more understandable than Paxos's value-adoption approach — you never have to reason about a leader lacking committed data, because such a leader can never be elected in the first place.
</details>

2. Why can't a leader commit a previous-term entry just because it is on a majority?

<details><summary>Answer</summary>
Because a future leader might not have that entry and could overwrite it. The scenario (§1.7): an old-term entry reaches a majority via a later leader, is "committed" by count, then that leader crashes and a new leader lacking the entry overwrites it — losing a committed entry. The fix: only *directly* commit current-term entries; previous-term entries commit *indirectly*, beneath a current-term committed entry, at which point the election restriction guarantees any future leader has the anchoring entry (and thus everything beneath it). The deep reason is that "committed" must mean "protected by the election restriction," and only current-term entries (and what lies beneath them once anchored) enjoy that protection. Replica-count alone does not confer election-restriction protection on an old-term entry, so counting is insufficient for it. This aligns the definition of "committed" with the definition of "durable across leader changes," which is what commitment must mean.
</details>

3. What role do randomized election timeouts play, and what breaks without them?

<details><summary>Answer</summary>
They break the symmetry that causes split votes. Without randomization, followers time out simultaneously, all become candidates, split the vote so no one gets a majority, and the cluster can stay leaderless indefinitely (election storm) — a liveness failure. With randomization, one candidate usually times out first and wins before others start, and repeated ties are unlikely. This is the file-01 escape route "randomization breaks symmetry" applied to leader election. Safety is never affected; only liveness.
</details>

4. How is Raft's term related to Paxos's ballot number?

<details><summary>Answer</summary>
They are the same concept — a monotonic logical clock for leadership that fences stale leaders. Raft's "if you see a higher term, step down and adopt it" is Paxos's ballot ratchet. A term-3 leader partitioned away is fenced when the cluster advances to term 4, exactly as a ballot-3 proposer is fenced when acceptors promise to ballot 5. The term is Raft's name for the universal epoch/fencing mechanism seen throughout Phase 4.
</details>

### Applied questions

The applied questions put you in concrete scenarios where you must trace the protocol and predict outcomes — the closest thing to real debugging. Track each server's log (terms per index) and current term on paper as events unfold, exactly as in the §7b worked example. The skill these build — "given this durable state and these quorums, what is safe and what happened?" — is precisely what you need when diagnosing a real Raft incident from logs. Resist the urge to reason abstractly; the value is in the concrete tracing.

5. A 5-node cluster; a committed entry is on {S1, S2, S3}. Can a candidate whose log lacks that entry win an election? Why?

<details><summary>Answer</summary>
No. To win, the candidate needs a majority (3 votes). Any 3-server majority intersects {S1, S2, S3} in at least one server. That server holds the committed entry, so its log is more up-to-date than the candidate's (which lacks it); by the election restriction, it refuses to vote for the candidate. So the candidate cannot assemble a majority of votes — it cannot win. This is Leader Completeness enforced by quorum intersection plus the up-to-date rule.
</details>

6. A follower's log is [1,1,2,2] and the leader's is [1,1,3]. Walk through how the leader repairs the follower.

<details><summary>Answer</summary>
The leader sends AppendEntries with prevLogIndex=2, prevLogTerm=1, entries=[3:term3]. The follower's log[2] is term 1 (matches prevLogTerm), so the consistency check passes; the follower sees its index-3 entry (term 2) conflicts with the incoming term-3 entry, truncates from index 3 (discarding both term-2 entries), and appends the term-3 entry. Follower log becomes [1,1,3], matching the leader. The old uncommitted term-2 entries are safely discarded.
</details>

7. Your Raft cluster keeps electing and deposing leaders every few seconds. What are the likely causes and fixes?

<details><summary>Answer</summary>
Likely causes: election timeout too short relative to network RTT or leader load (spurious timeouts); heartbeat interval too close to the election timeout (heartbeats not arriving in time); insufficient timeout randomization (repeated split votes); or slow disk making the leader's persist-before-reply too slow, delaying heartbeats. Fixes: widen and randomize the election timeout well above RTT; set heartbeat interval to ~1/10 of it; ensure fast durable storage; reduce leader load. This is a liveness (not safety) problem.
</details>

### Interview questions

The interview questions rehearse crisp, out-loud explanations — the kind you would give a colleague or interviewer under time pressure. The goal is clarity and correctness in a minute or two, hitting the key mechanisms (terms, majority votes, election restriction, quorum intersection) without getting lost in detail. Practice saying these aloud; being able to explain Raft's election and safety clearly is a strong signal of understanding, and the ability to walk through the previous-term commit subtlety on demand is a classic distinguishing question for senior distributed-systems roles.

8. Walk me through Raft's leader election and explain what prevents two leaders in one term.

<details><summary>Answer</summary>
A follower whose randomized election timer fires becomes a candidate, increments its term, votes for itself, persists, and requests votes. Peers grant a vote if the term is current, they haven't voted this term, and the candidate's log is up-to-date. A majority makes the candidate leader. Two leaders in one term is impossible because each server votes at most once per term and a majority is required — two candidates cannot both get a majority in the same term, since their majorities would overlap on a server that voted only once. This is Election Safety.
</details>

### Interview questions (continued)
9. Your Raft-based system acknowledged a write to a client, but after a leader crash the write seems to have vanished. What could have gone wrong?

<details><summary>Answer</summary>
Most likely the implementation replied to the client *before* the entry was committed on a majority (a serious bug — reply only after commit), or it committed a *previous-term* entry by replica-count (violating §1.7), which a new leader lacking it then overwrote. A correct Raft acknowledges only after majority-commit of a current-term-anchored entry, which the election restriction then protects. If the write was genuinely committed correctly, it cannot vanish — Leader Completeness guarantees any new leader has it. So the bug is almost certainly premature acknowledgment or a previous-term commit violation.
</details>

10. Why does Raft append a no-op entry when a new leader is elected?

<details><summary>Answer</summary>
Because a leader can only *directly* commit entries from its own term (§1.7), any uncommitted entries left by previous leaders would linger uncommitted until a new client command arrives. Appending a no-op in the current term gives the leader something to commit immediately; once the no-op is on a majority, it commits, and everything beneath it — including the leftover previous-term entries — commits indirectly, protected by the election restriction. The no-op closes the previous-term gap promptly and confirms the leader can make progress, without waiting for client traffic.
</details>

### Advanced / stretch

The stretch questions push toward the formal (the layered safety proof), the operationally-intricate (membership change, linearizable reads), and the comparative (Raft vs. Paxos as two solutions to the same problem). These are the questions a distributed-systems specialist should engage with, and working them — even partially — moves you from "I understand Raft" to "I can reason about consensus design." Do not be discouraged if they are hard; the attempt itself deepens understanding, and each connects Raft back to the general principles of files 01–02.

11. State the five Raft safety properties and explain how they layer to yield State Machine Safety.
10. Explain joint consensus and why a naive config swap can cause split-brain; compare with single-server changes.
11. Explain the read-index technique and the leader-lease alternative for linearizable reads, including the clock assumption a lease introduces.
12. Contrast Raft's election restriction with Paxos's adopt-highest rule as two solutions to preserving committed entries across leader changes.

---

## 13. Hands-on exercises

Raft is unique among the algorithms in this phase in that *implementing it fully is a realistic and highly-recommended learning exercise* — this is the whole point of its understandability goal. The exercises below build a complete Raft (election, replication, persistence, snapshots) culminating in a linearizable key-value store, mirroring the famous MIT 6.824 labs. Do them in Go with a deterministic simulator and an adversarial test harness that injects partitions, crashes, and message reordering, and run everything under `-race`. The single most valuable habit: when a test fails, reconstruct the message-sequence chart from your logs (using terms and indices to order events) and find the surprising interleaving — that is where every Raft bug hides, and building the skill of reading interleavings from logs is as valuable as the implementation itself.

Implement in Go (preferred) or Python, with a deterministic simulator and fault injection; run under `-race`. Raft is the ideal algorithm to implement fully — it is teachable, and doing so cements every concept.

A word on *how* to approach implementing Raft, since it is the recommended path to mastery. Build incrementally, testing each layer before adding the next: election first (Exercise 1), then replication (2), then persistence (3), then the advanced features (4), then the full service (5). Resist the temptation to write it all at once — Raft's subtlety means a bug in an early layer will manifest confusingly in a later one. Use a deterministic simulator with a controllable clock and network from the start, so failures are reproducible; a flaky, hard-to-reproduce test failure in Raft is nearly impossible to debug. And when a test fails, always reconstruct the message-sequence chart from your logs to find the surprising interleaving. This incremental, deterministic, chart-driven approach is how the successful 6.824 students work, and it is far more effective than heroic all-at-once implementation followed by debugging chaos.

### Exercise 1 — Starter: Leader election
Implement the three server states, the RequestVote RPC with the election restriction, and randomized election timeouts. Verify that exactly one leader is elected per term across many runs, even with simultaneous timeouts (Election Safety).

*Why this matters:* Election is the foundation, and the election restriction is the safety linchpin. Getting the up-to-date comparison and one-vote-per-term rule right is where Leader Completeness begins. Extend it to inject simultaneous timeouts and confirm randomization resolves the split votes.

### Exercise 2 — Intermediate: Log replication
Add AppendEntries with the consistency check, nextIndex back-off, and commit-index advancement (with the current-term rule). Verify a leader brings a divergent follower's log into agreement and commits entries on a majority.

*Why this matters:* Replication and repair are Raft's steady-state work, and the previous-term commit rule (§1.7) is the subtlest safety point. Deliberately give a follower a divergent log and watch the consistency check reject then repair it. Then try committing a previous-term entry by count and construct the scenario where it gets lost — the visceral lesson behind the current-term rule.

### Exercise 3 — Intermediate: Persistence and crash-recovery
Add persistence of currentTerm, votedFor, and log (write before replying). Simulate crashes and restarts, verifying no server votes twice in a term and no committed entry is lost.

*Why this matters:* Crash-recovery safety is where naive implementations fail. Building persistence-before-reply and testing it under crash injection teaches why the ordering is non-negotiable. Deliberately reply-before-persist and construct a double-vote to see Election Safety break.

### Exercise 4 — Advanced: Snapshots and membership change
Add snapshotting (InstallSnapshot, log compaction) and single-server membership changes. Verify a lagging follower can catch up via snapshot and that adding/removing a server never creates two leaders.

*Why this matters:* These are the "beyond the paper's core" features every real Raft needs, and both are subtle (snapshot/consistency-check interaction, reconfiguration overlap). Building them teaches why production Raft is far more than the core algorithm. Test membership change under partition to confirm no split-brain.

### Exercise 5 — Project: A linearizable key-value store on Raft (the 6.824 lab)
Build a fault-tolerant key-value store: clients send Get/Put/Append to the leader; writes go through Raft; all replicas apply the log deterministically. Implement linearizable reads (read-index or lease), client-request deduplication (for at-least-once retries), and snapshots. Test against an adversarial suite injecting partitions, crashes, and reordering, verifying linearizability throughout.

*Why this matters:* This is the full replicated-state-machine payoff and the canonical Raft learning project (MIT 6.824). It integrates every concept: election, replication, persistence, snapshots, linearizable reads, and idempotent client handling. Pay attention to determinism (thread inputs through the log), to reply-only-after-commit, and to deduplicating retried client requests (so at-least-once delivery is effectively-once). Completing it is the closest you can get to having built a real consensus system.

### Exercise 6 — Bonus: Model-check Raft's safety in TLA+
Write (or study the existing) TLA+ specification of Raft and model-check its safety invariants — especially Leader Completeness and State Machine Safety — across all interleavings with crashes and a bounded number of terms. Then deliberately remove the previous-term commit rule and watch the checker find a counterexample where a committed entry is lost.

*Why this matters:* Raft's authors provided a TLA+ specification, and model-checking is how the algorithm's correctness was independently verified. Building or studying the spec teaches you to think about the *state space* of executions rather than a single happy path, and finding a machine-generated counterexample to the broken (no previous-term rule) variant is a visceral demonstration of why that rule is not optional. This connects the informal safety argument of §1.6–1.7 to the formal-methods practice that keeps production Raft honest.

### Exercise 7 — Bonus: Reproduce an election storm
Configure a cluster with a too-short election timeout, too little randomization, or a simulated slow disk, and reproduce a sustained election storm (repeated leader churn). Then fix each cause and confirm stability returns.

*Why this matters:* Election storms are the most common Raft liveness failure in production, and reproducing them deliberately teaches the broadcastTime ≪ electionTimeout ≪ MTBF inequality viscerally. You will see exactly how violating the left inequality (slow disk, tight timeout) or insufficient randomization causes churn, and how the fixes restore stability. This is the operational skill of tuning Raft, learned by breaking and fixing it — far more durable than reading the guidance.

---

## 14. Common misconceptions

The misconceptions below are the beliefs most likely to cause trouble — either a subtle implementation bug or a mistaken architectural decision. Each is a plausible half-truth, which is what makes it dangerous. Notice how several trace to the same roots: overrating Raft relative to Paxos (they are equivalent), or misunderstanding *when* an entry is truly committed (the previous-term subtlety), or conflating "the leader has it" with "it is safe to read/serve." As you read, if any "wrong" version sounds reasonable, that is precisely the belief most worth correcting, because it is the one likeliest to produce a data-loss or linearizability bug in a real system.

The misconceptions below trip up even experienced engineers because each is a plausible half-truth. Read slowly; the "wrong" version that sounds reasonable is the one most worth correcting.

### Misconception 0: Raft's strong leader is a single point of failure that makes it fragile
- ❌ **Wrong:** Because everything goes through one leader, a Raft cluster is fragile — the leader is a SPOF.
- ✅ **Right:** The leader is a single point of *coordination* at any instant, but *not* a single point of *failure*: if the leader dies, the cluster automatically elects a new one from the surviving majority (after an election-timeout gap). The strong leader trades a brief failover pause for understandability and simple reasoning, but the cluster as a whole tolerates any minority failure, including the leader's. "One leader at a time" is not "one leader forever" — leadership is a role that fails over safely.

### Misconception 1: Raft is fundamentally more powerful than Paxos
- ❌ **Wrong:** Raft is a stronger/better algorithm that Paxos can't match.
- ✅ **Right:** Raft and Paxos provide *identical* guarantees. Raft's advantage is *understandability and implementability*, not capability. Its constraints (strong leader, no gaps, in-order commit) are simplifications, not extra power. Choose Raft for ease of correct implementation, not for a nonexistent capability edge.

### Misconception 1b: Raft prevents partitions or network failures
- ❌ **Wrong:** Running Raft means network partitions and failures won't affect your system.
- ✅ **Right:** Raft does not prevent failures — it *survives* them. During a partition, the minority side *stops making progress* (it cannot form a quorum), which is correct behavior (it prevents split-brain) but means those clients experience unavailability. Raft guarantees safety through failures and liveness once a majority is reachable; it does not make failures disappear. Clients on the minority side of a partition will see errors until the partition heals — that is the CP choice, working as designed.

### Misconception 2: An entry on a majority is always committed
- ❌ **Wrong:** Once an entry is replicated to a majority, it is committed.
- ✅ **Right:** True only for *current-term* entries. A *previous-term* entry on a majority is *not* safely committed by count alone — a future leader lacking it could overwrite it. It becomes committed only indirectly, beneath a current-term committed entry. This is the §1.7 rule and the most common Raft safety bug.

### Misconception 2b: A newly-elected leader can immediately serve requests as if nothing changed
- ❌ **Wrong:** Once elected, the leader is fully up to date and can serve reads and writes immediately.
- ✅ **Right:** A new leader must first *catch up*: it may have leftover uncommitted previous-term entries to resolve (via a no-op commit), and it must confirm it has committed something in its own term before safely serving linearizable reads. It also does not yet know how far each follower's log matches (nextIndex is optimistic and corrected by back-off). So there is a brief "settling" period after election before the leader is fully operational — another reason leadership stability matters, since each election incurs this settling cost.

### Misconception 3: The leader can serve reads directly without any coordination
- ❌ **Wrong:** Reads are cheap — the leader just returns its state, no consensus needed.
- ✅ **Right:** A leader partitioned away may still think it leads and serve stale data. Linearizable reads require confirming current leadership (read-index via a heartbeat round) or a properly-bounded leader lease. Naive "read from the leader" can violate linearizability.

### Misconception 4: More Raft nodes means higher availability
- ❌ **Wrong:** Adding nodes to a Raft cluster makes it more available.
- ✅ **Right:** More nodes means a *larger* quorum needed for progress (7 nodes need 4 up vs. 3 nodes needing 2). Bigger clusters tolerate more failures but have higher write latency and *lower* write availability under multiple failures. Size for your actual fault-tolerance and latency needs; odd sizes only.

### Misconception 4b: A follower's log is authoritative if it's longer than the leader's
- ❌ **Wrong:** If a follower has more entries than the leader, those extra entries should be kept.
- ✅ **Right:** The leader's log is *always* authoritative. A follower with extra (uncommitted) entries beyond where it diverges from the leader will have them *truncated* — the leader forces its log onto followers. This is safe because the election restriction guarantees the leader has all *committed* entries; the follower's extra entries were necessarily uncommitted (from a superseded leader) and are correctly discarded. "Longer" does not mean "more correct."

### Misconception 4c: Raft avoids the FLP impossibility
- ❌ **Wrong:** Raft's leader-based design lets it guarantee progress, escaping FLP.
- ✅ **Right:** Raft is safe always but live only conditionally, exactly like Paxos. Its liveness gap is the election storm (repeated split votes), the analog of dueling proposers, prevented (not eliminated) by randomized timeouts. Under adversarial timing, Raft can fail to elect a leader indefinitely — FLP holds. No consensus algorithm escapes it; they only make the bad case rare.

### Misconception 4d: Persisting state is optional if you have replication
- ❌ **Wrong:** Since a majority holds each committed entry, individual servers don't need to persist — they can recover from peers.
- ✅ **Right:** Persistence is required for safety, not just durability. A server that crashes and restarts without its persisted currentTerm/votedFor could vote twice in a term (breaking Election Safety); without its persisted log it could lose entries it had acknowledged. Recovering *entries* from peers is possible for log data, but the vote and term must be remembered locally *before* replying — replication does not substitute for the per-server persistence that prevents double-voting and stale-term action.

### Misconception 5: Randomized election timeouts are just a performance tweak
- ❌ **Wrong:** Randomizing timeouts is a minor optimization for faster elections.
- ✅ **Right:** Randomization is *essential for liveness* — without it, simultaneous timeouts cause repeated split votes and the cluster can stay leaderless indefinitely (an election storm). It is Raft's implementation of the file-01 escape route "randomization breaks symmetry," and it is the difference between a cluster that recovers quickly and one that livelocks.

---

## 15. Summary and connections

We opened with a company insisting on one CEO per numbered term and a relay race with one baton per lap. We can now map every clause: "one CEO per term, elected by a majority" is Election Safety via majority vote; "only elect a candidate whose minute-book is up to date" is the election restriction; "the CEO is the sole author, members only copy" is the strong leader and one-directional log flow; "a minute is official once a majority has it" is commitment by majority; "wait a randomly-staggered while before a new election" is the randomized election timeout. Every whimsical detail of the analogies maps onto a load-bearing mechanism — a sign the analogies were carrying real weight rather than mere decoration.

Raft is the culmination of the consensus story so far: a correct, complete, and — crucially — *understandable* solution to the replicated-log problem, providing the same guarantees as Multi-Paxos in a form ordinary teams can implement, operate, and reason about. Its success is a testament to the thesis that understandability is a first-class engineering property, and its ubiquity across cloud-native infrastructure is the proof.

Raft is a consensus algorithm for a replicated log, designed for *understandability* while providing the *same guarantees* as Multi-Paxos. Its organizing principle is the **strong leader**: at most one leader per numbered **term**, all requests through the leader, entries flowing only leader-to-follower. It decomposes consensus into three digestible sub-problems — **leader election** (randomized timeouts pick one leader per term), **log replication** (the leader replicates entries, committed once on a majority), and **safety** (the five properties, anchored by the election restriction). The term is Raft's fencing epoch; the election restriction is its safety linchpin, guaranteeing (via quorum intersection) that any new leader has all committed entries; and the subtle previous-term commit rule (§1.7) ensures replica-counting never loses an old-term entry.

The five safety properties are the heart of the correctness story, and they are worth being able to recite and, more importantly, to *explain the enforcement of*: Election Safety (one vote per term + majority), Leader Append-Only (leader log authoritative), Log Matching (consistency check + one entry per index per term), Leader Completeness (election restriction + quorum intersection), and State Machine Safety (all of the above + in-order deterministic apply). They form a layered structure culminating in State Machine Safety, the property clients actually care about — that the replicated cluster behaves as one consistent machine. Understanding how each lower property feeds the next, and which mechanism enforces each, is understanding Raft's correctness, and it mirrors exactly how Paxos's P2 was built from acceptor rules plus quorum intersection.

If you take away one organizing principle, let it be that *Raft is Multi-Paxos with the design fixed and the vocabulary clarified.* Every Paxos concept from file 02 has a Raft counterpart: term = ballot number; election = Phase 1; AppendEntries = Phase 2; "leader forces its log onto followers" = per-slot adopt-highest; the election restriction = the safety that a new leader never contradicts committed history. The genuine differences — mandatory strong leader, no log gaps, in-order commit — are *constraints Raft imposes to aid understanding*, not new capabilities. And the deepest lesson is the same safety/liveness split as always: safety comes from terms, quorums, and the election restriction (unconditional); liveness comes from randomized timeouts and a stable leader (conditional on partial synchrony).

The connections forward are direct. **Coordination services** — the next file — are Raft (and Zab) productized: **etcd** *is* a Raft-based coordination service, and its leases, watches, and leader-election recipes are built directly on the Raft log you now understand. **Distributed locks and fencing** reuse Raft's *term* as the fencing epoch: a lock granted by etcd carries a monotonic revision that fences stale holders, exactly as the term fences stale leaders. **Sharded data stores** (CockroachDB, TiDB) compose thousands of Raft groups, applying the horizontal-scaling pattern from file 02. And the **replicated state machine** built by applying Raft's committed log deterministically is the master application from file 01, now concretely realized. Raft is where the abstract consensus theory of files 01–02 becomes a system you can actually build and operate.

One connection deserves emphasis because it sets up the next file: Raft (and its cousin Zab) is exactly what coordination services *run inside*. When you use etcd, you are using a Raft cluster behind an API; when you use ZooKeeper, a Zab cluster. The next file's leader-election recipes, distributed locks, and configuration stores are all built *on top of* a replicated log that is managed by an algorithm exactly like the one in this file. So everything you now understand about terms, elections, replication, and the commit rule is the *foundation* on which the coordination-service primitives are constructed. The relationship is layered: file 03 (Raft) is the engine; file 04 (coordination services) is the vehicle built around it; file 05 (locks and fencing) is a specific journey that vehicle enables. Understanding the engine deeply is what lets you reason correctly about the vehicle and the journey.

To close the arc of files 01–03: file 01 posed the *problem* (consensus) and its *limit* (FLP); file 02 gave the *first solution* (Paxos) and its deep structure; this file gave the *understandable, implementable solution* (Raft). Together they equip you to reason about any agreement mechanism, because they cover the full conceptual span — the problem, the impossibility, the escapes, and two concrete realizations. Everything ahead (coordination services, locks and fencing) is *application* of this foundation. When you meet etcd's leader election, or a distributed lock's fencing token, you will recognize the term/epoch, the quorum, the election restriction, and the safety/liveness split — because they are the same ideas, in new clothing, that these three files established.

A final piece of advice: to *truly* learn Raft, implement it — ideally the MIT 6.824 labs — against an adversarial test suite. Reading builds recognition; implementing builds the deep understanding that lets you reason about failures, tune timeouts, and recognize the subtle bugs (previous-term commit, election-restriction edges, persistence races) that only appear under specific interleavings. But for *production*, use a mature implementation (etcd, or a battle-tested Raft library) — the same "understand deeply, deploy tested" posture from the Paxos file. Raft lowered the barrier to correct consensus enough that implementing it is a reasonable learning exercise, but the gap between a working lab implementation and a production-hardened one (snapshots, membership change, linearizable reads, extensive fault testing) is still substantial. Understand Raft well enough to implement it; deploy someone else's hardened implementation.

---

To close the connections, it is worth naming the *arc* of files 01–03. File 01 established the *problem* (consensus), its *impossibility* (FLP), and the *escape routes* (partial synchrony, randomization). File 02 gave the *first solution* (Paxos), teaching the deep structure — quorum intersection, adopt-highest, safety-from-invariants — in its most general form. File 03 (this one) gave the *understandable, implementable solution* (Raft), the same structure with the degrees of freedom removed. The remaining files build *upward* from this foundation: coordination services *productize* Raft so you never implement it; distributed locks *apply* it and reveal that even a consensus-backed lock needs fencing. You now hold the complete conceptual toolkit — problem, impossibility, escapes, and two concrete solutions — and everything ahead is application and refinement of what these three files established.

If you retain one sentence from all of Raft, let it be: *safety comes from terms, quorums, and the election restriction (a new leader can only win if it has all committed entries); liveness comes from randomized timeouts and a stable leader.* That sentence is the whole algorithm's soul, and it is the same safety/liveness split, in Raft's vocabulary, that has run through every file of this phase.

One closing thought that unifies the whole file: if Paxos taught you *that* consensus is solvable and *why* (quorum intersection, adopt-highest, safety-from-invariants), Raft teaches you *how to actually build it* — with a small state machine, two RPCs, and a handful of invariants you can hold in your head. The two are complementary halves of consensus mastery: Paxos for the deep structure, Raft for the buildable realization. Having both, you are equipped not just to use consensus but to understand, debug, and reason about any consensus-backed system you encounter.

## 16. Notation / quick reference

Before the reference tables, a portable summary you can carry into any Raft discussion: *terms order time and fence stale leaders; elections (with the up-to-date restriction) pick one leader per term; the leader replicates an append-only log, committed on a majority; only current-term entries commit directly; deterministic in-order application of the identical log yields identical state.* That single run-on sentence, plus the five safety properties and the two key diagrams (previous-term hazard §6.4, fencing timeline §6.5), is enough to reconstruct Raft from scratch. If you can produce that summary and those diagrams from memory, you have internalized Raft at the level this file aimed for.

Consistent notation: servers number `n`, majority is ⌊n/2⌋ + 1; `currentTerm`, `votedFor`, and `log` are persistent; `commitIndex`/`lastApplied` are volatile; a term is a monotonic leadership clock; an entry is committed when on a majority *and* (if from a previous term) anchored beneath a current-term committed entry.

- **n** — number of servers; majority = ⌊n/2⌋ + 1, tolerates ⌊(n−1)/2⌋ failures.
- **term** — monotonic leadership clock / fencing epoch; ≤1 leader per term.
- **currentTerm / votedFor / log** — persistent state (write before reply).
- **commitIndex / lastApplied** — highest committed / highest applied index.
- **nextIndex / matchIndex** — leader's per-follower replication bookkeeping.
- **RequestVote / AppendEntries** — the two RPCs (≈ Paxos Phase 1 / Phase 2).
- **Election restriction** — vote only for an up-to-date candidate.
- **Log Matching** — same (index, term) ⇒ identical prefixes.
- **Leader Completeness** — a leader has all previously-committed entries.
- **Previous-term commit rule** — only directly commit current-term entries.

| Symbol / term | Meaning |
|---|---|
| n | number of servers |
| ⌊n/2⌋+1 | majority quorum |
| term | leadership clock / fencing epoch |
| currentTerm/votedFor/log | persistent state |
| commitIndex | highest committed index |
| nextIndex/matchIndex | leader replication bookkeeping |
| election restriction | up-to-date requirement to win |
| Leader Completeness | new leader has all committed entries |

Recall the cross-protocol map from file 01: Raft's *term* = Paxos *ballot* = Zab *epoch* = lock *fencing token*; Raft's *election* = Paxos *Phase 1*; Raft's *AppendEntries* = Paxos *Phase 2*. Holding these equivalences in mind lets you move fluidly between the consensus algorithms and recognize that, beneath the vocabulary, they all solve the one consensus problem of file 01.

This quick reference, together with the five safety properties, the broadcastTime ≪ electionTimeout ≪ MTBF inequality, and the two key diagrams (previous-term hazard §6.4, fencing timeline §6.5), constitutes a portable mental model of Raft you can carry into any consensus discussion, interview, or design review. If you can reconstruct the algorithm from these anchors — notation, safety properties, timing inequality, and diagrams — you have internalized Raft at the level this file set out to teach. And because Raft is Multi-Paxos repackaged, that same understanding transfers directly to Paxos and forward to the coordination services and locks built atop consensus. You now hold, across files 01–03, the complete conceptual toolkit for reasoning about agreement in distributed systems: the problem, its impossibility, the escapes, and two concrete, understood solutions.

