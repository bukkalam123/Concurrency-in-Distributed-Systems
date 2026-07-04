# 4. Consensus and Coordination

This is the theoretical and practical heart of distributed systems. **Consensus** is the problem of getting a group of nodes to agree on a single value — a leader, the next log entry, a configuration change — despite failures and asynchrony. Almost every hard coordination task (leader election, replicated state machines, distributed locks, atomic commit) reduces to consensus. This phase covers **the consensus problem** (including the FLP impossibility that makes it hard), **Paxos** (the foundational algorithm), **Raft** (the understandable modern default), **leader election and coordination services**, and **distributed locks and fencing** (why holding a lock is never enough).

The progression is deliberate: **the consensus problem** frames *why* agreement is so hard and *what* impossibility results constrain us. **Paxos** is the seminal (and famously subtle) solution. **Raft** repackages the same guarantees for humans. **Coordination services** (ZooKeeper, etcd) are consensus productized into reusable recipes. **Distributed locks and fencing** apply it all — and reveal the classic trap of thinking a lock alone provides safety.

> **Mental model for the phase:** consensus is a committee trying to agree on one decision while members keep stepping out for coffee (crashing), the phone lines cut out (partitions), and everyone's watch is wrong (asynchrony). **The consensus problem** proves that in the worst case a purely asynchronous committee can be stalled forever by a single unreliable member (FLP). **Paxos** and **Raft** are two rulebooks for reaching agreement anyway, using majority votes so no two conflicting decisions can both win. **Coordination services** are a hired professional secretary that runs the committee for you. **Fencing tokens** are the numbered authorization stamps that stop a member who *thinks* they're still chair (but was replaced) from wrecking things.

---

## How consensus and coordination connect

```
   ┌──────────────────────────────────────────────────────────┐
   │ THE PROBLEM:   Agreement · Validity · Termination · FLP    │
   ├──────────────────────────────────────────────────────────┤
   │ PAXOS:         Prepare/Accept · Quorums · Multi-Paxos     │
   ├──────────────────────────────────────────────────────────┤
   │ RAFT:          Leader election · Log replication · Safety  │
   ├──────────────────────────────────────────────────────────┤
   │ COORDINATION:  ZooKeeper/etcd · Leader election · Recipes  │
   ├──────────────────────────────────────────────────────────┤
   │ LOCKS:         Leases · Fencing tokens · Redlock pitfalls  │
   └──────────────────────────────────────────────────────────┘
          ▲              ▲                 ▲
          │              │                 │
    Why it's hard   How to agree    How to apply safely
          │              │                 │
          └──────────────┴─────────────────┘
              Coordination for every reliable system
```

| Topic | Key contribution | Limitation |
|---|---|---|
| The Consensus Problem | Defines agreement and its impossibility limits | FLP: no async algorithm is both safe & live |
| Paxos | First proven-correct consensus algorithm | Notoriously hard to understand/implement |
| Raft | Understandable consensus with clear roles | Still requires careful, correct implementation |
| Coordination Services | Reusable consensus (locks, config, election) | External dependency; must be run correctly |
| Distributed Locks & Fencing | Safe mutual exclusion across nodes | Locks alone are unsafe without fencing |

---

## The Consensus Problem

**Consensus** requires nodes to agree on one value satisfying three properties: **agreement** (no two correct nodes decide differently), **validity** (the decided value was proposed by someone), and **termination** (every correct node eventually decides). The **FLP impossibility** result proves that in a purely asynchronous system with even one crash-faulty node, no deterministic algorithm can guarantee both safety and termination. Real systems escape FLP via **partial synchrony** (timeouts) or **randomization**.

> **Intuition:** consensus underlies everything — leader election is "agree on who's leader," atomic commit is "agree to commit or abort," a replicated log is "agree on entry #i." FLP doesn't say consensus is impossible in practice; it says you can't guarantee it will *always* finish in a fully asynchronous world. Timeouts give you "eventually synchronous" behavior that lets progress happen.

| Concept | Why it matters |
|---|---|
| **Agreement / validity / termination** | The correctness contract for consensus |
| **FLP impossibility** | Why perfect async consensus can't exist |
| **Replicated state machine** | Consensus on a log = fault-tolerant service |
| **Atomic broadcast** | Equivalent to consensus (total-order delivery) |
| **Partial synchrony / randomization** | The practical escape hatches from FLP |

```
Replicated State Machine:
   agree on log[0], log[1], log[2], ...   (via consensus)
   apply in order → every replica reaches identical state
```

**(See [`01-the-consensus-problem.md`](depth/04-consensus-and-coordination/01-the-consensus-problem.md).)**

---

## Paxos

**Paxos** is the foundational consensus algorithm. In **basic Paxos**, **proposers** propose values, **acceptors** vote, and **learners** learn the outcome. It runs in two phases: **prepare** (a proposer picks a ballot number and asks acceptors to promise not to accept lower ballots) and **accept** (the proposer asks acceptors to accept its value). **Quorum intersection** (majorities always overlap) guarantees safety. **Multi-Paxos** optimizes a stream of decisions by electing a stable leader.

> **Intuition:** Paxos's safety rests on one trick: any two majorities share at least one acceptor, so a value that got a majority can never be "forgotten." The prepare phase makes a proposer *adopt* any value that might already have been chosen, ensuring it never contradicts a prior decision. It's correct — but the paper's subtlety is legendary, which is exactly why Raft was created.

| Concept | Why it matters |
|---|---|
| **Proposers/acceptors/learners** | The three Paxos roles |
| **Ballot/proposal numbers** | Ordering proposals to break ties safely |
| **Prepare + Accept phases** | The two-round protocol |
| **Quorum intersection** | Why majorities guarantee safety |
| **Multi-Paxos** | Efficient consensus on a sequence of values |

```
Phase 1 (Prepare):  Proposer → Acceptors: prepare(n)
                    Acceptors → Proposer: promise(n, prevAccepted?)
Phase 2 (Accept):   Proposer → Acceptors: accept(n, value)
                    Acceptors → Learners: accepted(n, value)
   (n = monotonically increasing ballot number; majority required)
```

**(See [`02-paxos.md`](depth/04-consensus-and-coordination/02-paxos.md).)**

---

## Raft

**Raft** provides the same guarantees as Multi-Paxos but is designed for understandability. Time is divided into **terms** (a logical clock); each term has at most one **leader**, elected by majority vote. The leader accepts client commands, appends them to its **log**, and replicates them; an entry is **committed** once stored on a majority. Raft's safety rests on five invariants: **Election Safety, Leader Append-Only, Log Matching, Leader Completeness, State Machine Safety**.

> **Intuition:** Raft decomposes consensus into three understandable subproblems: **leader election** (pick one boss per term), **log replication** (the boss dictates entries to followers), and **safety** (rules ensuring a new boss never erases committed work). A candidate needs an up-to-date log to win an election, which guarantees committed entries survive leader changes.

| Concept | Why it matters |
|---|---|
| **Terms** | A logical clock detecting stale leaders |
| **Leader election** | Randomized timeouts pick one leader/term |
| **Log replication** | AppendEntries RPC propagates commands |
| **Commit rule** | Majority replication makes an entry durable |
| **Safety invariants** | Guarantee no committed entry is ever lost |

```
Follower ──(timeout)──▶ Candidate ──(majority votes)──▶ Leader
    ▲                        │                             │
    └────(higher term seen / AppendEntries from leader)────┘
Log:  [t1:x=1][t1:y=2][t2:z=3]   committed once on majority
```

**(See [`03-raft.md`](depth/04-consensus-and-coordination/03-raft.md).)**

---

## Leader Election and Coordination Services

Many systems don't implement consensus themselves — they delegate to a **coordination service** like **ZooKeeper** (Zab protocol) or **etcd** (Raft). These provide a small, strongly-consistent, hierarchical key-value store with **watches**, **ephemeral nodes**, and **sequential nodes** — the building blocks for **leader election**, **service discovery**, **distributed configuration**, **group membership**, and **barriers**. Classic election algorithms (**Bully**, **Ring**) illustrate the fundamentals.

> **Intuition:** a coordination service is a highly reliable "source of truth" the rest of your cluster consults. Leader election becomes: everyone tries to create the same ephemeral znode; whoever succeeds is leader; if they crash, the znode vanishes and others get notified to re-elect. You get consensus's guarantees without implementing Raft yourself.

| Concept | Why it matters |
|---|---|
| **Ephemeral / sequential znodes** | Primitives for election and locks |
| **Watches** | Event-driven notification of changes |
| **Bully & Ring algorithms** | Classic leader-election mechanics |
| **Service discovery / config** | Central use cases for coordination services |
| **Herd effect** | Why naive watches don't scale |

```
Leader election via ephemeral sequential nodes:
   /election/n_0001  (this node)  ← smallest = leader
   /election/n_0002  → watches n_0001; becomes leader if it disappears
   /election/n_0003  → watches n_0002
```

**(See [`04-leader-election-and-coordination-services.md`](depth/04-consensus-and-coordination/04-leader-election-and-coordination-services.md).)**

---

## Distributed Locks and Fencing

A **distributed lock** grants one node exclusive access to a resource across the cluster. But locks are dangerous: a lock holder can pause (GC, VM freeze) past its **lease** expiry, a new holder is granted the lock, and now *two* nodes think they hold it. The fix is a **fencing token** — a monotonically increasing number issued with each lock grant; the protected resource rejects any operation carrying a stale token. **Redlock** is a cautionary tale in getting this wrong.

> **Intuition:** the lock service saying "you have the lock" is not enough, because your process might be frozen and not realize the lease expired. Fencing tokens make the *resource itself* the final arbiter: "I only accept writes with token ≥ the highest I've seen." An old, resurrected lock holder shows up with token 33, but the storage already saw token 34 — rejected. Safety preserved.

| Concept | Why it matters |
|---|---|
| **Lease-based locks** | Locks with automatic expiry |
| **GC pause / clock skew** | Why a held lock can silently become invalid |
| **Fencing token** | Monotonic token making stale holders harmless |
| **Redlock debate** | A real-world lesson in unsafe locking |
| **Idempotency** | Complements fencing for safe retries |

```
Client A gets lock, token=33 ─┐ (then GC-pauses...)
Lease expires; Client B gets lock, token=34 → writes (accepted)
Client A wakes, writes with token=33 → REJECTED (34 already seen)
```

**(See [`05-distributed-locks-and-fencing.md`](depth/04-consensus-and-coordination/05-distributed-locks-and-fencing.md).)**

---

## Glossary of key terms (Phase 4)

| Term | Definition |
|---|---|
| **Consensus** | Agreement on a single value among distributed nodes |
| **Agreement / validity / termination** | The three correctness properties of consensus |
| **FLP impossibility** | No async deterministic algorithm guarantees consensus with 1 crash |
| **Replicated state machine** | Identical state via applying an agreed-upon log |
| **Atomic broadcast** | Total-order reliable delivery; equivalent to consensus |
| **Paxos** | The foundational two-phase consensus algorithm |
| **Ballot number** | Monotonic proposal identifier in Paxos |
| **Quorum intersection** | Any two majorities share a member (safety basis) |
| **Raft** | An understandability-focused consensus algorithm |
| **Term** | Raft's logical clock; one leader per term |
| **Log matching** | Raft invariant: identical prefixes imply identical logs |
| **Coordination service** | Consensus productized (ZooKeeper, etcd) |
| **Ephemeral node** | A znode that vanishes when its session ends |
| **Lease** | A time-bounded grant of a lock/role |
| **Fencing token** | Monotonic token rejecting stale lock holders |

---

## Common pitfalls (Phase 4)

- **Rolling your own consensus** — subtle bugs cause data loss; reuse Raft/Paxos libraries.
- **Assuming a single leader exists** — network partitions cause split-brain; use fencing.
- **Trusting a distributed lock without a fencing token** — GC pauses violate exclusivity.
- **Not persisting durable state before replying** — Raft requires currentTerm/votedFor/log on disk.
- **Ignoring the FLP result** — expecting guaranteed termination without timeouts/randomization.
- **Using even-sized clusters** — no majority tiebreak; prefer odd numbers (3, 5, 7).

---

## Best practices & when to use what

| Need | Use |
|---|---|
| Agree on a replicated log | Raft (understandable) or Multi-Paxos |
| Off-the-shelf coordination | etcd (Raft) or ZooKeeper (Zab) |
| Leader election | Ephemeral znodes / etcd leases, not ad-hoc |
| Distributed mutual exclusion | Lease + **fencing token**, always |
| Fault-tolerant cluster size | Odd number (3/5/7) for clean majorities |
| Safe retries under at-least-once | Idempotent operations + fencing |

## Recommended learning order within Phase 4

```
The Consensus Problem → Paxos → Raft →
Leader Election & Coordination Services →
Distributed Locks & Fencing →
(Phase 5: Messaging and Communication)
```

## Further reading

- Fischer, Lynch & Paterson (1985), *Impossibility of Distributed Consensus with One Faulty Process*.
- Lamport (1998/2001), *The Part-Time Parliament* & *Paxos Made Simple*.
- Ongaro & Ousterhout (2014), *In Search of an Understandable Consensus Algorithm (Raft)*.
- Hunt et al. (2010), *ZooKeeper: Wait-free Coordination for Internet-scale Systems*.
- Kleppmann (2016), *How to do distributed locking* (fencing tokens).
