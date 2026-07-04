# AGENTS.md — Concurrency in Distributed Systems Project

> This file is loaded into every Claude Code session. Keep it focused on what the
> agent **cannot infer** from reading the codebase. Do not duplicate what linters,
> formatters, or CI already enforce deterministically.

---

## 1. Project Overview

- **What this project does:** Learning and experimenting with Concurrency in Distributed Systems — from the theoretical foundations of concurrency and consistency through consensus algorithms, coordination primitives, and production-grade distributed data systems.
- **Primary language:** Go (1.21+) with supporting examples in Java and Python (3.10+)
- **Runtime target:** Local development / multi-node clusters / containers (Docker Compose, Kubernetes)
- **Package manager:** Go modules (`go mod`) / pip / uv

---

## 2. Repository Layout

```
.
├── notebooks/            # Executable notebooks and runnable simulations for learning
│   ├── 01-foundations/   # Concurrency & time/order foundations
│   ├── 02-consistency/   # Consistency & replication models
│   ├── 03-consensus/     # Consensus & coordination algorithms
│   ├── 04-coordination/  # Locks, leases, transactions
│   ├── 05-messaging/     # Message passing, queues, streaming
│   ├── 06-fault-tolerance/ # Failure detection, recovery, resilience
│   ├── 07-applied/       # Distributed data stores, system design
│   └── 08-advanced/      # CRDTs, formal verification, performance
├── src/                  # Source code for reusable modules
│   ├── primitives/       # Concurrency primitives (mutexes, channels, actors)
│   ├── consensus/        # Consensus implementations (Raft, Paxos, etc.)
│   ├── replication/      # Replication and consistency protocols
│   ├── coordination/     # Distributed locks, leader election, clocks
│   ├── messaging/        # Message passing, queues, pub/sub
│   ├── simulation/       # Deterministic simulators for testing distributed logic
│   └── utils/            # Shared helpers and config
├── scripts/              # Standalone scripts (cluster bootstrap, benchmarks, chaos)
├── tests/                # Unit, integration, and simulation-based tests
├── configs/              # YAML/JSON config files for clusters and experiments
├── deploy/               # Docker Compose / Kubernetes manifests for local clusters
├── benchmarks/           # Throughput/latency benchmark harnesses and results
├── go.mod                # Go module definition
├── requirements.txt      # Pinned Python dependencies (for supporting examples)
├── .env.example          # Template for environment variables
├── README.md             # Learning roadmap and project overview
└── Agents.md             # ← this file
```

> When creating new files, follow this layout exactly. Never place source modules
> in the root of the repo — use `src/` or `scripts/`.

---

## 3. Toolchain & Commands

| Task | Command |
|---|---|
| Install Go dependencies | `go mod download` |
| Install Python dependencies | `pip install -r requirements.txt` |
| Run all Go tests | `go test ./...` |
| Run all tests with race detector | `go test -race ./...` |
| Run specific test | `go test ./src/consensus -run TestRaftElection -v` |
| Run Python tests | `pytest tests/` |
| Lint (Go) | `golangci-lint run` |
| Format (Go) | `gofmt -w . && goimports -w .` |
| Lint / Format (Python) | `ruff check . && ruff format .` |
| Vet | `go vet ./...` |
| Run a script | `go run scripts/<script_name>.go` |
| Start a local cluster | `docker compose -f deploy/docker-compose.yaml up` |
| Run a benchmark | `go test -bench=. ./benchmarks/...` |
| Run a chaos/fault test | `go test -tags=chaos ./tests/chaos` |

**Always run `gofmt -w . && go vet ./...` (and `ruff format . && ruff check .` for Python) before finishing any coding task.**
**Always run concurrency-sensitive tests with `-race`.** Never propose raw one-liners for anything non-trivial — write a script.

---

## 4. Engineering Best Practices

### 4.1 Error Handling

- Use explicit, wrapped errors: `fmt.Errorf("failed to append log entry: %w", err)` in Go;
  specific exception types in Python (never bare `except:`).
- Never ignore returned errors — handle or propagate them.
- Distinguish transient (retryable) errors from permanent ones; encode this in the type.
- Use `context.Context` for cancellation and deadlines on every blocking/RPC call.
- Return early on failure conditions — avoid deep nesting.

### 4.2 Naming

- Follow language idioms: [Effective Go](https://go.dev/doc/effective_go) and
  [PEP 8](https://peps.python.org/pep-0008/).
- Go: `MixedCaps`/`mixedCaps`, exported identifiers `PascalCase`; Python: `snake_case`.
- Be descriptive about distributed concepts: `commitIndex`, `leaderEpoch`, `lamportClock`,
  not `ci`, `le`, `lc`.
- Name goroutines' purpose in comments; name channels by what they carry (`appendCh`, `doneCh`).

### 4.3 Types & Interfaces

- Add type hints to all Python function signatures; use `from __future__ import annotations`.
- In Go, define small interfaces at the point of use (e.g., `type Transport interface { Send(...) }`).
- Model messages/RPCs as explicit structs with versioned fields — never untyped maps on the wire.
- Make illegal states unrepresentable where possible (e.g., separate types per node role).

### 4.4 Imports & Modules

- Group imports: stdlib → third-party → local, separated by blank lines.
- Use module-relative imports; never wildcard imports.
- Keep imports at the top of the file — no inline imports unless genuinely necessary.

### 4.5 Dependencies

- Do not add new dependencies without discussion. Prefer the standard library first
  (Go's `sync`, `context`, `net/rpc`; Python's `asyncio`, `threading`, `queue`).
- Pin versions (`go.mod` with exact versions; `requirements.txt` with `==`).
- Use `.env` files for credentials and endpoints — never hardcode secrets or hostnames.

### 4.6 Testing

- Tests mirror source layout: `src/consensus/raft.go` → `src/consensus/raft_test.go`.
- Prefer **deterministic simulation testing**: inject a virtual clock and a controllable
  network so tests are reproducible despite concurrency.
- Always run concurrency code under the **race detector** (`go test -race`).
- Use table-driven tests in Go and `@pytest.mark.parametrize` in Python.
- Test for **safety** (nothing bad happens) and **liveness** (something good eventually happens)
  properties separately.
- Use fault injection: dropped/duplicated/reordered messages, partitions, node crashes, clock skew.
- Mark slow/cluster tests: `//go:build integration` or `@pytest.mark.slow`.

### 4.7 Logging & Observability

- Use structured logging (`log/slog` in Go, `logging` in Python) with named loggers.
- Always include distributed context: node ID, term/epoch, request ID, logical clock.
  ```go
  logger.Info("append entries", "node", nodeID, "term", term, "prevIndex", prevIdx, "n", len(entries))
  ```
- Never use `print()`/`fmt.Println` for real logging in library code.
- Emit metrics for latency, throughput, and queue depth; propagate trace/correlation IDs across RPCs.
- Log levels: `DEBUG` for message-level internals, `INFO` for state transitions,
  `WARN` for recoverable issues (retries, elections), `ERROR` for failures.

---

## 5. Distributed-Systems-Specific Conventions

### 5.1 Time & Ordering

- Never trust wall-clock time for ordering across nodes. Use **logical clocks**
  (Lamport) or **vector clocks** for causality; use hybrid logical clocks (HLC) when
  physical time is also needed.
  ```go
  // Lamport clock update on receive
  local = max(local, received) + 1
  ```
- Treat clock skew as a first-class failure mode; bound it explicitly where relied upon (e.g., leases).
- Document the ordering guarantee every API provides (none, FIFO, causal, total).

### 5.2 Consistency & Replication

- State the consistency model explicitly for every operation: linearizable, sequential,
  causal, or eventual.
- Understand and cite the **CAP** and **PACELC** tradeoffs a design makes.
- For replication, document quorum sizes: with N replicas, `R + W > N` gives read-your-write
  overlap. Justify chosen `R`, `W`, `N`.
- Prefer idempotent operations so retries are safe under at-least-once delivery.

### 5.3 Consensus & Coordination

- Reuse a well-understood algorithm (Raft) unless there is a strong reason not to;
  document the invariants (Election Safety, Leader Append-Only, Log Matching, State
  Machine Safety).
- Persist durable state (currentTerm, votedFor, log) **before** responding to RPCs.
- Never assume a single leader without a fencing token / epoch to reject stale leaders.
- For distributed locks, always use **fencing tokens** — locks alone are not safe under GC pauses.

### 5.4 Messaging & Delivery Semantics

- Be explicit about delivery semantics: at-most-once, at-least-once, exactly-once (usually
  effectively-once via idempotency + dedup).
- Assume messages can be lost, duplicated, delayed, and reordered. Design for it.
- Use bounded queues and backpressure; never unbounded buffering.
- Include a monotonic sequence number and a unique message/request ID on every message.

### 5.5 Concurrency Primitives

- Prefer message passing (channels/actors) over shared memory where feasible;
  "share memory by communicating."
- When sharing memory, protect it with the smallest possible critical section and a clear
  lock ordering to avoid deadlock. Document the lock hierarchy.
- Avoid data races unconditionally — every shared mutable variable needs synchronization.
- Prefer `context.Context` cancellation over ad-hoc stop flags for goroutine lifecycle.
- Bound concurrency (worker pools, semaphores) — never spawn unbounded goroutines/threads.

### 5.6 Fault Tolerance

- Design for partial failure: any node or link can fail at any time, independently.
- Use timeouts + retries with **exponential backoff and jitter**; make retries idempotent.
- Add failure detectors (heartbeats with phi-accrual or fixed timeouts) and document their assumptions.
- Test recovery paths: crash-restart, network partition heal, and message storms.

---

## 6. Notebook / Simulation Conventions

- One clear purpose per notebook/simulation — title it descriptively
  (e.g., `01_lamport_clocks_from_scratch`).
- Number files to indicate learning order within each phase.
- Make simulations **deterministic** given a seed so results are reproducible.
- Add markdown/comment cells explaining what each section demonstrates and why.
- Extract reusable logic into `src/`; keep notebooks/sims for exploration only.
- Include a "Key Takeaways" section at the end of each notebook/simulation.

---

## 7. Git Workflow

- Branch naming: `feat/<short-description>`, `fix/<short-description>`,
  `chore/<short-description>`.
- Commit style: Conventional Commits — `feat: ...`, `fix: ...`, `docs: ...`.
- **Never commit directly to `main`.**
- **Never commit secrets, API keys, tokens, endpoints, or `.env` files.**
- **Never commit large logs, benchmark artifacts, or cluster state** — use `.gitignore`.
- Each logical change = one commit.
- Run formatters, `go vet ./...`, and `go test -race ./...` before committing.

---

## 8. What Claude Should NOT Do

- **Do not** introduce data races — every shared variable must be synchronized.
- **Do not** use wall-clock time for cross-node ordering or correctness.
- **Do not** assume reliable, ordered, exactly-once message delivery by default.
- **Do not** implement a bespoke consensus protocol when Raft/Paxos fits — and never without proofs/tests.
- **Do not** use distributed locks without fencing tokens.
- **Do not** spawn unbounded goroutines/threads or use unbounded queues.
- **Do not** ignore returned errors or swallow exceptions silently.
- **Do not** block on RPCs without a `context` deadline/cancellation.
- **Do not** hardcode hostnames, ports, or credentials — use config/env variables.
- **Do not** add new dependencies without being explicitly asked.

---

## 9. Preferred Patterns (Quick Reference)

| Situation | Preferred pattern |
|---|---|
| Goroutine lifecycle | `context.Context` cancellation + `errgroup` / `WaitGroup` |
| Shared state | Message passing (channels/actors); mutex only for small critical sections |
| Cross-node ordering | Lamport / vector / hybrid logical clocks — never wall clock |
| Consensus | Raft (well-tested library or carefully verified implementation) |
| Leader election | Raft/Zab, or lease-based election with fencing tokens |
| Distributed lock | Lease + **fencing token**; e.g., etcd/ZooKeeper-backed |
| Retries | Exponential backoff + jitter, idempotent operations |
| Delivery semantics | At-least-once + idempotent consumers (effectively-once) |
| Replication tuning | Quorum with `R + W > N`; document `N`, `R`, `W` |
| Backpressure | Bounded queues + worker pools / semaphores |
| Testing distributed logic | Deterministic simulation + fault injection + `-race` |
| Failure detection | Heartbeats (fixed timeout or phi-accrual) with documented assumptions |

---

## 10. Definition of Done

A task is complete when:

1. Formatters exit clean (`gofmt`/`ruff format` produce no diff).
2. `go vet ./...` and linters exit 0.
3. `go test -race ./...` (and `pytest tests/`) exit 0 with no unexpected failures.
4. Concurrency code is race-free and covered by simulation/fault-injection tests.
5. Each API documents its consistency, ordering, and delivery guarantees.
6. No hardcoded secrets, hostnames, ports, or credentials in the code.
7. Retries are idempotent and use backoff + jitter.
8. Safety and liveness properties are explicitly tested where applicable.
9. Results/benchmarks are reproducible (seeds set, cluster config documented).

---

## 11. When Creating Readme / Learning Files

Each topic file must follow this template:

1. **Mental model** — An intuitive analogy at the top in a blockquote.
2. **Prerequisites / Builds toward** — Links to related files.
3. **What is it?** — Detailed explanation with subsections, worked step-by-step examples (message traces, timelines), and formal framing (invariants, guarantees).
4. **Why do we need it?** — Motivation and problems it solves.
5. **What happens without it?** — Failure scenarios, anomalies, or impossibility results if this concept didn't exist.
6. **Side-by-side comparison** — Multiple comparison tables (e.g., consistency models, algorithms, tradeoffs).
7. **How it works** — Walkthrough with 8-10 code examples (Go, Python; pseudocode for protocols) and message/state-transition traces.
8. **Diagram** — 3-5 ASCII diagrams (timelines, message sequence charts, state machines, topologies).
9. **Code snippet** — A complete, runnable example demonstrating the concept (ideally with the race detector clean).
10. **Common pitfalls & gotchas** — Implementation mistakes to avoid (races, split-brain, lost updates, deadlock).
11. **Best practices & when to use vs. not** — Decision guide with tradeoffs.
12. **Glossary** — Key terms defined.
13. **Further reading** — Papers (Lamport, Raft, Dynamo, etc.), textbooks (DDIA), and tutorials.
14. **Test your understanding** — 8 questions at increasing difficulty (conceptual, applied, interview).
15. **Hands-on exercises** — 5 exercises from starter to project level (e.g., implement a Lamport clock → build a mini Raft).
16. **Common misconceptions** — 5 items with ❌/✅ format.
