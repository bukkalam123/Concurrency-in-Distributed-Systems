# 1. Concurrency Foundations

Before a single machine can cooperate with a thousand others across a network, it must first juggle many activities *inside itself* correctly. This phase covers the four pillars that everything else in distributed systems is built on: **processes, threads, and goroutines** (the units of concurrent execution), **synchronization primitives** (the tools that make shared state safe), **race conditions, deadlocks, and livelocks** (the hazards you must avoid), and **the memory model and happens-before** (the rules that define what "correct" even means). Skip this phase and you'll build distributed systems on a foundation of sand — chasing Heisenbugs that vanish when you add a print statement.

The progression is deliberate: **execution units** give you the "who" — the independent activities that run concurrently. **Synchronization primitives** give you the "how" — the tools to coordinate them safely. **Hazards** teach you the "what goes wrong" — the failure modes that emerge when coordination is imperfect. **The memory model** gives you the "why" — the formal rules that determine whether your code is actually correct or just accidentally working today.

> **Mental model for the phase:** think of concurrency as a busy restaurant kitchen. **Processes and threads** are the cooks — each working independently, some sharing the same station (shared memory), some passing plates down a line (message passing). **Synchronization primitives** are the rules for the shared cutting board: only one cook at a time, take a ticket, wait your turn. **Race conditions and deadlocks** are the disasters — two cooks grabbing the same knife, or each waiting for the other to move first. **The memory model** is the kitchen's physics: whether a cook can actually *see* the ingredient another cook just placed down, or whether it's still "in transit" in their memory.

---

## How the foundations connect

```
   ┌──────────────────────────────────────────────────────────┐
   │ EXECUTION UNITS:  Processes · Threads · Goroutines        │
   ├──────────────────────────────────────────────────────────┤
   │ SYNCHRONIZATION:  Mutexes · Semaphores · Condition vars   │
   ├──────────────────────────────────────────────────────────┤
   │ HAZARDS:          Races · Deadlocks · Livelocks           │
   ├──────────────────────────────────────────────────────────┤
   │ MEMORY MODEL:     Happens-before · Reordering · Barriers  │
   └──────────────────────────────────────────────────────────┘
          ▲                 ▲                  ▲
          │                 │                  │
     Who runs        How they coordinate   What "correct" means
          │                 │                  │
          └─────────────────┴──────────────────┘
              Every concurrent & distributed program
```

| Topic | Key contribution | Limitation |
|---|---|---|
| Processes, Threads, Goroutines | Units of concurrent execution and their scheduling | Alone, they corrupt shared state |
| Synchronization Primitives | Make shared state access safe and coordinated | Introduce deadlock/contention risk |
| Races, Deadlocks, Livelocks | Names and fixes for the classic hazards | Detection is hard; prevention needs discipline |
| Memory Model & Happens-Before | Defines when writes become visible | Abstract — needs primitives to enforce |

---

## Processes, Threads, and Goroutines

**Execution units** are the independent activities a system runs concurrently. A **process** has its own isolated memory; a **thread** shares memory with its siblings; a **goroutine** (or green thread) is a lightweight task multiplexed onto OS threads by a runtime scheduler. The two great models of concurrency are **shared memory** (threads reading/writing common variables) and **message passing** (independent tasks communicating over channels).

> **Intuition:** concurrency is *dealing with* many things at once (structure); parallelism is *doing* many things at once (execution). You can have concurrency on a single core — the scheduler rapidly switches between tasks — while parallelism needs multiple cores. Go's mantra: "Don't communicate by sharing memory; share memory by communicating."

| Concept | Why it matters |
|---|---|
| **Process vs. thread** | Isolation vs. sharing; the cost of context switches |
| **Goroutines / green threads** | Cheap concurrency (thousands of tasks per machine) |
| **M:N scheduling** | How runtimes map many tasks onto few OS threads |
| **Shared memory vs. message passing** | The two paradigms all coordination reduces to |
| **Concurrency ≠ parallelism** | Structure vs. simultaneous execution |

```go
package main

import (
	"fmt"
	"sync"
)

func main() {
	var wg sync.WaitGroup
	results := make(chan int, 5)
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func(n int) { // launch a goroutine (cheap concurrent task)
			defer wg.Done()
			results <- n * n
		}(i)
	}
	wg.Wait()
	close(results)
	for r := range results { // collect via message passing, not shared memory
		fmt.Println(r)
	}
}
```

**(See [`01-processes-threads-and-goroutines.md`](depth/01-concurrency-foundations/01-processes-threads-and-goroutines.md).)**

---

## Synchronization Primitives

**Synchronization primitives** are the tools that make concurrent access to shared state safe. A **mutex** enforces mutual exclusion (one thread in the critical section at a time); a **read-write lock** allows many readers or one writer; a **semaphore** limits concurrency to N; a **condition variable** lets a thread wait until some predicate becomes true; **atomics** provide lock-free updates to single values.

> **Intuition:** a mutex is the single key to a bathroom — whoever holds it is inside, everyone else waits. A semaphore with count 3 is a parking lot with 3 spaces. A condition variable is a "wake me when the coffee is ready" pager, so you don't burn CPU polling. The golden rule: hold the lock for the *shortest* possible time.

| Concept | Why it matters |
|---|---|
| **Mutex** | The basic mutual-exclusion primitive |
| **RWMutex** | Optimizes read-heavy workloads |
| **Semaphore** | Bounds concurrency (connection pools, rate limits) |
| **Condition variable** | Efficient waiting for a predicate |
| **Atomics & memory barriers** | Lock-free single-variable updates |

```go
package main

import (
	"fmt"
	"sync"
)

type Counter struct {
	mu sync.Mutex
	n  int
}

func (c *Counter) Inc() {
	c.mu.Lock()         // enter critical section
	defer c.mu.Unlock() // always release, even on panic
	c.n++
}

func main() {
	c := &Counter{}
	var wg sync.WaitGroup
	for i := 0; i < 1000; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); c.Inc() }()
	}
	wg.Wait()
	fmt.Println(c.n) // exactly 1000 — no lost updates
}
```

**(See [`02-synchronization-primitives.md`](depth/01-concurrency-foundations/02-synchronization-primitives.md).)**

---

## Race Conditions, Deadlocks, and Livelocks

These are the three classic concurrency hazards. A **data race** occurs when two threads access the same memory concurrently and at least one writes, with no synchronization — the result is undefined. A **deadlock** is when threads wait forever in a cycle (each holding what the other needs). A **livelock** is when threads keep changing state in response to each other but make no progress. **Starvation** is when a thread never gets scheduled.

> **Intuition:** a *data race* is two people editing the same document without coordination — the last save silently wins. A *deadlock* is two people in a narrow hallway, each stepping aside in the same direction forever... no, that's livelock: a *deadlock* is each refusing to move until the other moves first. Deadlock needs all four Coffman conditions (mutual exclusion, hold-and-wait, no preemption, circular wait) — break any one and you're safe.

| Concept | Why it matters |
|---|---|
| **Data race vs. race condition** | Memory-level vs. logic-level bug |
| **Coffman conditions** | The four ingredients of every deadlock |
| **Lock ordering** | The simplest deadlock-prevention discipline |
| **Livelock & starvation** | Progress failures without a hard stop |
| **Priority inversion** | Low-priority task blocks a high-priority one |

```go
// A data race: run with `go run -race`
package main

import "sync"

func main() {
	var x int
	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); x++ }() // RACE: unsynchronized write
	}
	wg.Wait()
	_ = x
}
// Fix: protect x with a mutex or use atomic.AddInt64.
```

**(See [`03-race-conditions-deadlocks-livelocks.md`](depth/01-concurrency-foundations/03-race-conditions-deadlocks-livelocks.md).)**

---

## The Memory Model and Happens-Before

A **memory model** defines when a write by one thread becomes *visible* to a read by another. Modern CPUs and compilers **reorder** operations for speed, so without rules, "obvious" code breaks. The **happens-before** relation is the formal contract: if event A happens-before event B, then A's effects are guaranteed visible to B. Synchronization primitives (locks, atomics with acquire/release semantics) are what *establish* happens-before edges.

> **Intuition:** each CPU core has its own scratchpad (caches, store buffers). A write isn't magically everywhere at once — it has to be *published*. Happens-before is the rulebook for publication: unlocking a mutex "publishes" everything you wrote; locking it "subscribes" to those writes. Without an established happens-before edge, a reader may see stale data — or nothing at all — even long after the write.

| Concept | Why it matters |
|---|---|
| **Sequential consistency** | The intuitive (but expensive) ideal ordering |
| **Instruction reordering** | Why compilers/CPUs break naive assumptions |
| **Happens-before** | The formal visibility guarantee |
| **Acquire/release semantics** | How atomics establish ordering cheaply |
| **Memory barriers/fences** | Hardware primitives enforcing order |

```go
package main

import (
	"fmt"
	"sync"
)

var (
	data  int
	ready bool
	mu    sync.Mutex
)

func producer() {
	mu.Lock()
	data = 42        // write happens-before the unlock
	ready = true
	mu.Unlock()      // publishes data and ready
}

func consumer() {
	mu.Lock()        // subscribes to producer's writes
	if ready {
		fmt.Println(data) // guaranteed to see 42, never a stale value
	}
	mu.Unlock()
}
```

**(See [`04-memory-model-and-happens-before.md`](depth/01-concurrency-foundations/04-memory-model-and-happens-before.md).)**

---

## Glossary of key terms (Phase 1)

| Term | Definition |
|---|---|
| **Process** | An executing program with its own isolated address space |
| **Thread** | An execution context sharing memory with sibling threads |
| **Goroutine** | A lightweight task scheduled by the Go runtime onto OS threads |
| **Concurrency** | Structuring a program as independently executing tasks |
| **Parallelism** | Actually executing multiple tasks simultaneously (multi-core) |
| **Critical section** | Code that must not be run by more than one thread at once |
| **Mutex** | Mutual-exclusion lock granting exclusive access |
| **Semaphore** | A counter limiting concurrent access to N |
| **Condition variable** | A primitive to wait/signal on a predicate |
| **Data race** | Unsynchronized concurrent access with at least one write |
| **Deadlock** | A cycle of threads each waiting on another forever |
| **Livelock** | Threads active but making no progress |
| **Starvation** | A thread perpetually denied a needed resource |
| **Happens-before** | A relation guaranteeing one event's effects are visible to another |
| **Memory barrier** | A hardware instruction forbidding reordering across it |

---

## Common pitfalls (Phase 1)

- **Assuming operations are atomic** — `x++` is read-modify-write, not one step.
- **Confusing a data race with a race condition** — you can have a logic race even with locks.
- **Holding locks too long** — kills throughput and invites deadlock.
- **Inconsistent lock ordering** — the #1 cause of deadlocks; always acquire in a fixed order.
- **Trusting "it worked in testing"** — races are nondeterministic; always run the race detector.
- **Busy-waiting instead of using condition variables** — burns CPU and can starve others.

---

## Best practices & when to use what

| Need | Use |
|---|---|
| Coordinate independent tasks | Message passing (channels) over shared memory |
| Protect a small shared variable | Atomic operations |
| Protect a larger critical section | Mutex (held briefly) |
| Read-heavy shared data | RWMutex |
| Limit concurrency to N | Semaphore / buffered channel |
| Wait for a condition | Condition variable, not busy-wait |
| Prove correctness of concurrent code | Race detector + stress tests |

## Recommended learning order within Phase 1

```
Processes, Threads & Goroutines → Synchronization Primitives →
Races, Deadlocks & Livelocks → Memory Model & Happens-Before →
(Phase 2: Distributed System Fundamentals)
```

## Further reading

- Herlihy & Shavit (2012), *The Art of Multiprocessor Programming*.
- Butenhof (1997), *Programming with POSIX Threads*.
- The Go Memory Model — https://go.dev/ref/mem
- Cox-Buday (2017), *Concurrency in Go*.
- Dijkstra (1965), *Cooperating Sequential Processes*.
