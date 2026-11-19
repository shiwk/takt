# Ordo design: layered event-driven architecture

Status: draft for review. This document describes the target architecture.
[ARCHITECTURE.md](ARCHITECTURE.md) describes what is implemented today. Nothing
here is implemented yet unless explicitly marked.

## 1. Summary

Ordo is an **agent scheduling control plane**, not a message broker. The
target architecture separates three concerns:

1. **Transport** moves events and commands. It is replaceable: an in-process
   dispatcher in the local profile, HTTP for runners, and optionally NATS or
   Kafka for event fan-out. Ordo does not implement a broker.
2. **Control plane** is the single authority for flow/job state, leases,
   quotas, retries and cancellation. It publishes facts; it does not run agents.
3. **Agent protocol** describes work to a harness (Claude Code, Codex, dsh) and
   carries progress, artifacts, cancellation and approval.

These are **deployment profiles, not different systems**. The local and
distributed profiles run the same controller, contracts, scheduler and agent
protocol. They differ only in the `StateStore` and `EventTransport` adapters and
in topology. Distributed execution does not require a broker: a shared store
plus remote runners is enough. A broker is an optional adapter for event fan-out
to external roles.

Events are used for notification and integration. The scheduler remains the
only writer of scheduling state. This is **event-driven orchestration**, not
pure choreography.

The design deliberately rejects two tempting shortcuts:

- Turning the scheduler into a free-for-all pub/sub system where every role
  decides what runs next. That loses global concurrency, leases, retries and a
  single answer to "what is this flow doing?".
- Evolving the legacy in-process bus into a distributed broker. That is a
  multi-year infrastructure project, not agent scheduling.

## 2. Decision summary

| ID | Decision | Rationale |
| --- | --- | --- |
| D1 | Keep one scheduling authority | Leases, global caps and retries need a single writer |
| D2 | Events are facts; commands are requests | Prevents distributed races and event spaghetti |
| D3 | Do not build a broker | Delivery, replication and partitioning are commodity infrastructure |
| D4 | Runners pull leases; events do not assign work | Runner capacity and backpressure stay under control |
| D5 | Store is the source of truth; outbox publishes events | State and events cannot diverge on crash |
| D6 | One writer per flow; leader first, partitioning later | Correctness before multi-controller scale |
| D7 | Freeze the legacy bus; extract semantics, not code | xslplan still depends on it |
| D8 | One architecture, two deployment profiles | Local and distributed share contracts, state machine and agent protocol; only store/transport adapters change |

## 3. Goals and non-goals

### Goals

- An event-driven programming model: every state change is published as an
  immutable fact that roles can subscribe to.
- A single scheduling authority for leases, quotas, retries, cancellation and
  budgets.
- Pluggable transport: in-process now, broker later, without changing the
  contracts seen by roles or runtimes.
- Pluggable agent runtimes: Claude Code first, Codex second, dsh experimental.
- Single-node deployment first, with interfaces that preserve a distributed
  migration path.
- A small, testable, open-source core with no business logic.

### Non-goals

- A general-purpose message broker or event-store product.
- Pure choreography with no central state machine.
- Exactly-once execution. The system provides at-least-once execution and
  idempotency boundaries.
- Authentication, TLS and multi-tenancy in the local profile.
- Replacing Kafka, NATS or RabbitMQ.

## 4. Principles

1. **Events are facts; commands are requests.** Events are past-tense,
   immutable and broadcast. Commands are imperative, addressed and may be
   rejected.
2. **One writer per job and flow.** Only the scheduler mutates lifecycle
   state. Subscribers may react to events and submit commands; they never write
   scheduling state directly.
3. **State is authoritative; events are derived.** A state transition and its
   event are committed atomically, then published from an outbox. Consumers can
   rebuild projections from events, but the scheduler never depends on a
   subscriber being online.
4. **At-least-once everywhere.** Delivery and execution may duplicate. Every
   consumer and runtime must be idempotent. Duplicate terminal writes are
   rejected by lease fencing, not by hope.
5. **Transport is replaceable.** No transport type appears in a contract.
6. **Resources are bounded.** Queues, retries, event rates and budgets have
   explicit limits. Backpressure is a design requirement, not an incident.
7. **Credentials never travel in events.** Artifacts are URIs; secrets are
   injected into the sandbox by the runtime adapter, not by the scheduler.

## 5. Layers

```text
+---------------------------------------------------------------+
| Agent protocol layer                                          |
| TaskEnvelope - Progress - ArtifactRef - Approval - Cancel     |
+---------------------------------------------------------------+
| Control plane                                                 |
| Scheduler - Flow/Job state machine - Lease/fencing - Quota    |
| Retry - Event log - Outbox - StateStore                       |
+---------------------------------------------------------------+
| Transport layer                                               |
| EventPublisher/Subscriber - CommandClient                     |
| InProcess - HTTP - NATS/Kafka (optional, event fan-out)       |
+---------------------------------------------------------------+
        ^                                       ^
        |                                       |
  Runtime adapters                      External roles
  (Claude Code/Codex/dsh)               (business subscribers)
```

### 5.1 Transport layer

Moves opaque envelopes. It does not assign work, enforce quotas or interpret
payloads. It provides publish/subscribe for events and request/response for
commands.

### 5.2 Control plane

Owns the flow/job state machine, leases, quotas, retry policy, cancellation,
the event log and the outbox. It decides **what may run next**; it never runs a
model or a tool.

### 5.3 Agent protocol layer

Describes a unit of work to a harness and carries the harness's observations
back. It defines the task envelope, progress, artifacts, cancellation and
approval. It does not decide scheduling.

### 5.4 Runtime adapters

Translate a `TaskEnvelope` into one specific harness, enforce the policy it can
enforce, report progress, observe cancellation and return a result. An adapter
never writes scheduling state and never receives credentials it does not need.

### 5.5 Events versus commands

| | Event | Command |
| --- | --- | --- |
| Meaning | Something happened | Do something |
| Tense | Past (`job.succeeded`) | Imperative (`CancelJob`) |
| Audience | Broadcast, zero or more subscribers | One handler, addressed |
| Result | No response | Accepted or rejected |
| Delivery | At-least-once, deduplicated by id | Request/response; retries only with an idempotency key |
| Examples | `flow.submitted`, `job.failed`, `job.progress_reported` | `SubmitFlow`, `CancelFlow`, `ApproveJob`, `CompleteJob` |

`A` never calls `B`. `A` completes, the scheduler records `job.succeeded`, and
the scheduler promotes `B` or publishes a fact that `B` subscribes to. The
dependency is data, not a direct invocation.

### 5.6 One architecture, two deployment profiles

The local and distributed profiles are the same system at different
infrastructure settings. The controller binary, the runner binary, the wire
contracts, the state machine, the scheduler invariants and the agent protocol
are identical.

| Concern | Local profile | Distributed profile |
| --- | --- | --- |
| Controller | one process | one active controller, standby later |
| State store | SQLite | Postgres |
| Event transport | in-process dispatcher | in-process or broker |
| Runner transport | loopback HTTP | network HTTP |
| Event fan-out | local subscribers and polling | broker subscribers and polling |
| Failure model | process crash | process crash, network partition, broker outage |

Only adapters change. The following are **not** allowed, because they would turn
the two profiles into different systems:

- Scheduler decisions inside an HTTP handler or a transport subscriber.
- In-memory pointers, local file paths or process-local ids in a wire contract.
- Correctness that depends on a single-process mutex; atomicity belongs to the
  store.
- A broker as the required work queue; runners must still lease.
- Roles calling scheduler internals instead of submitting commands.
- Profile-specific event types or state transitions.

The portability test is simple: the same contract, scheduler and agent-protocol
suites must pass against both profiles. Infrastructure-specific tests are
additional, not a replacement.

## 6. Contracts

### 6.1 Existing scheduling contracts

`Flow`, `FlowNode`, `Job`, `AgentSpec`, `Policy` and `Event` remain the wire
contracts. They are serialized as snake_case JSON and versioned under `/v1`.
See [ARCHITECTURE.md](ARCHITECTURE.md) for the current field list.

### 6.2 Job additions

| Field | Type | Purpose |
| --- | --- | --- |
| `lease_epoch` | uint64 | Fencing token. Incremented on every claim and reclaim. Heartbeat and completion must echo it. |
| `deadline_at_ms` | timestamp | Absolute deadline from `Policy.wall_seconds`, computed at claim time; zero means none. |
| `waiting_for` | string | Optional event/topic the job waits for while in `WaitingForEvent`. |
| `agent_spec` | object | Immutable snapshot of the `AgentSpec` at submission, used to build the `TaskEnvelope`. |

The snapshot is stored alongside the job (embedded or in a `job_specs` table).
Editing an agent definition must not change the meaning of a flow that has
already been submitted.

`lease_epoch` closes a real hole: with only `lease_owner`, a runner that lost
its lease and later reconnects under the same id can overwrite a newer attempt.
The epoch makes every write conditional on `(job_id, attempt, lease_epoch)`.

### 6.3 Event additions

| Field | Type | Purpose |
| --- | --- | --- |
| `schema_version` | string | Payload schema version, starting at `"1"`. Additive changes keep the version; breaking changes bump it. |
| `stream_seq` | uint64 | Optional global order assigned by the durable store or transport. Per-flow `seq` remains the client cursor. |

Event ids are stable and globally unique. Consumers deduplicate by `id` within
the retention window. Per-flow `seq` is unchanged and remains the cursor for
`GET /v1/flows/{id}/events?after=N`.

### 6.4 TaskEnvelope

```json
{
  "task_id": "job_...",
  "attempt": 1,
  "lease_epoch": 7,
  "flow_id": "flow_...",
  "node_id": "report",
  "agent": {
    "id": "report-writer",
    "runtime": "claude-code",
    "model": "claude-opus-5-5",
    "prompt_ref": "s3://bucket/prompts/report.md",
    "policy": {
      "sandbox": "workspace-write",
      "network": "none",
      "tools": ["Read", "Write"],
      "max_turns": 20,
      "wall_seconds": 600,
      "max_children": 0,
      "max_depth": 1
    }
  },
  "input_uri": "s3://bucket/input/...",
  "deadline_ms": 1700000600000,
  "budget": {
    "max_turns": 20,
    "wall_seconds": 600,
    "max_cost_usd": 1.5
  },
  "trace": {
    "traceparent": "00-...",
    "correlation_id": "flow_...",
    "causation_id": "evt_..."
  }
}
```

`input_uri` and `prompt_ref` are opaque. The adapter decides how to resolve
them. Large payloads are never inlined. The `budget` block is the resolved
subset of `agent.policy` so the adapter does not need to interpret policy
inheritance.

### 6.5 ProgressEvent

```json
{
  "task_id": "job_...",
  "attempt": 1,
  "lease_epoch": 7,
  "kind": "progress",
  "message": "wrote section 3 of 8",
  "artifact_uri": "",
  "usage": {"turns": 6, "input_tokens": 12000, "output_tokens": 3000, "cost_usd": 0.42}
}
```

`kind` is one of `progress`, `log`, `artifact`, `usage`. Progress is advisory
and sampled; the terminal result is authoritative. Progress events are rate
limited (default one per job per second) and coalesced. They are not retained
forever.

### 6.6 ArtifactRef

```json
{
  "uri": "s3://bucket/artifacts/flow_.../job_.../report.md",
  "media_type": "text/markdown",
  "bytes": 18422,
  "sha256": "..."
}
```

Artifacts live in an object store. Events carry references and hashes, never
content. Signed URLs are short-lived and never logged.

### 6.7 Event catalog

Scheduling events (current):

- `flow.submitted`, `flow.queued`, `flow.running`, `flow.succeeded`,
  `flow.failed`, `flow.canceled`
- `job.queued`, `job.started`, `job.succeeded`, `job.failed`,
  `job.retry_scheduled`, `job.lease_expired`, `job.canceled`

Agent protocol events (new):

- `job.progress_reported`
- `job.artifact_produced`
- `job.approval_requested`, `job.approval_granted`, `job.approval_denied`
- `job.budget_exceeded`

System events (new):

- `runner.registered`, `runner.lease_lost`
- `outbox.publish_failed`, `consumer.lagged`

All event types are past-tense facts. `job.progress_reported` reports an
observation; it never changes job state.

### 6.8 Subscription model

A subscription is defined by:

- event types or prefixes;
- an optional flow id, job id, agent id or runtime;
- a consumer group for competing consumers;
- a starting cursor and a durable checkpoint.

Ordering is guaranteed **per key** (flow id or job id), never globally. A
subscriber must not assume that events from different flows arrive in order.

The local profile exposes events through the existing per-flow cursor API. A
bounded in-process dispatcher serves local roles. The distributed profile can
map the same subscriptions onto broker subjects and consumer groups.

### 6.9 Idempotency

- Flow submission: existing `idempotency_key`.
- Job completion: unique on `(job_id, attempt, lease_epoch)`.
- Command handling: every command carries an idempotency key.
- Event consumers: deduplicate by event id and make handlers idempotent.
- Runtimes: external side effects are keyed by `task_id`; at-least-once
  execution is part of the contract.

## 7. Control plane

### 7.1 State machine

```text
Blocked --deps succeed--> Queued --lease--> Running --success--> Succeeded
                             ^                  |
                             |                  +--failure, budget left--> Queued (retry)
                             |                  +--budget exhausted-------> Failed
                             |
                             +--wait for fact-----> WaitingForEvent
                             |                          |
                             |                          +--fact arrives--> Queued
                             |
                             +--needs approval-----> WaitingForApproval
                                                        |
                                                        +--approved-------> Queued
                                                        +--denied/timeout--> Failed

Any non-terminal state --cancel--> Canceled
```

`WaitingForEvent` and `WaitingForApproval` can be entered from `Queued` or
`Running`. They are non-terminal, hold no lease and occupy no worker slot. They
leave when the condition is met or the timeout expires.

Cancellation is terminal. The scheduler marks the job `Canceled` and publishes
`job.canceled`; the runner aborts cooperatively and any later completion is
rejected by the epoch check. A separate `Canceling` state is deliberately not
introduced in the local profile.

### 7.2 Scheduler loop

The loop is synchronous and in-process in the local profile. Each tick:

1. Promote blocked jobs whose dependencies succeeded.
2. Promote waiting jobs whose event or approval arrived.
3. Reclaim expired leases and schedule retries with backoff.
4. Enforce deadlines and budgets.
5. Serve claims from runners.
6. Flush the outbox.

The scheduler stays the only component that mutates lifecycle state. In the
distributed profile it may run as a leader-elected singleton or be partitioned
by flow id.

### 7.3 Leases and fencing

A claim writes `lease_owner`, `lease_expires_at_ms` and increments
`lease_epoch`. A heartbeat extends the lease only if the owner and epoch match.
A completion is accepted only if the owner, epoch and attempt match and the
lease has not expired.

Reclaiming an expired lease increments the epoch. This makes the following
sequence safe:

1. Runner A claims job J at epoch 7.
2. A stalls; the lease expires.
3. The scheduler requeues J and runner B claims it at epoch 8.
4. A wakes up and tries to complete at epoch 7.
5. The write is rejected; B's result stands.

### 7.4 Quotas and fairness

Existing caps remain: global, per-runtime, per-model and per-flow. The design
adds:

- per-agent caps (an agent definition may be shared by many flows);
- deadline enforcement (`deadline_at_ms`);
- cost budgets from usage events;
- priority aging so a low-priority flow cannot starve forever.

The local profile keeps the current priority ordering (priority, creation time,
id). Weighted
fair queuing is future work. The limitation is documented rather than hidden.

### 7.5 Event log and outbox

A state transition and its event are committed in one store transaction. The
outbox row is part of that transaction:

```text
transaction:
  update job / flow
  append event
  append outbox(event_id, subject, payload, headers)
commit
publisher:
  read unpublished outbox rows
  publish to transport
  mark published
```

If the process dies between commit and publish, the outbox row survives and is
retried. If the transport accepts a publish but the acknowledgement is lost,
the event is published twice; consumers deduplicate by event id.

The outbox is for publishing, not for delivery. Once published, rows can be
removed after a grace period. Broker retention governs replay.

The current in-memory prototype can make the append atomic under the scheduler
mutex. A durable store must expose a transaction boundary; `StateStore` gains a
`commit(UnitOfWork)`-style API or equivalent. This is an internal change, not a
wire-contract change.

### 7.6 Store

| Profile | Store | Purpose |
| --- | --- | --- |
| Tests | `InMemoryStore` | Hermetic, deterministic |
| Local | `SqliteStore` | Single-node durability and restart recovery |
| Distributed | Postgres | Shared state for remote runners and controller failover |

Schema tables: `flows`, `jobs`, `events`, `outbox`, `idempotency_keys`,
`runners`. Lease columns live on `jobs`. Conditional updates map directly to
`UPDATE ... WHERE status = ... AND lease_epoch = ...`.

A transaction spans at most one flow. That keeps the single-writer rule
simple and makes future partitioning by `flow_id` possible.

### 7.7 Multi-controller

Ordered options:

1. **Single active controller, standby.** Runners and roles reconnect on
   failover. Simplest correct step; recommended first.
2. **Partitioned controllers.** Each controller owns a subset of flows by
   consistent hash. Per-flow state remains single-writer. Global caps become
   per-controller unless a shared counter is added.
3. **Concurrent controllers with shared conditional updates.** Theoretically
   possible, but global caps and fair ordering require distributed
   coordination. Not a goal for the distributed profile.

Do not promise multi-controller before the store transactions, fencing and
outbox are proven on a single controller.

## 8. Transport

### 8.1 Interface

```cpp
namespace ordo::transport {

struct EventEnvelope {
    std::string id;          // stable id, used for deduplication
    std::string key;         // ordering key: flow_id or job_id
    std::string type;        // e.g. "job.succeeded"
    std::string payload;     // serialized agent::Event
    std::string traceParent;
};

class EventPublisher {
public:
    virtual ~EventPublisher() = default;
    // Appends to the transport. Durability is provided by the outbox, not by
    // this call; an implementation may buffer.
    virtual void publish(const EventEnvelope& event) = 0;
};

class EventSubscriber {
public:
    using Handler = std::function<void(const EventEnvelope&)>;
    virtual ~EventSubscriber() = default;
    virtual Subscription subscribe(Filter filter, Handler handler) = 0;
};

class CommandClient {
public:
    virtual ~CommandClient() = default;
    virtual Result send(const Command& command) = 0;
};

} // namespace ordo::transport
```

`Subscription` is an RAII handle with a durable cursor. `publish` must not block
indefinitely; the outbox publisher owns retry and backoff.

### 8.2 Local profile: in-process and HTTP

- The controller publishes to an in-process dispatcher. Local roles subscribe
  there.
- External clients read events with the existing cursor API
  `GET /v1/flows/{id}/events?after=N`.
- Commands use the existing HTTP endpoints.
- Runners use HTTP lease/heartbeat/complete. They do not consume events to
  receive work.
- An SSE endpoint is optional and only when a local subscriber needs lower
  latency than polling.

The in-process dispatcher is a small new adapter over the event envelope. It is
**not** the legacy `Bus`/`Role` implementation: no role masks, no
`OfficeCenter`, no process-local `shared_ptr` events. It provides bounded
queues, type/flow/job filters and the same envelope as the broker adapter. If no
local subscriber exists yet, the dispatcher can be deferred; the event log and
the polling API are sufficient.

No broker is deployed in the local profile. The event transport interface exists
so that a broker can be added without touching the scheduler or the agent
protocol.

### 8.3 Distributed profile: broker for event fan-out (optional)

NATS JetStream is the recommended default for command/control: subjects, queue
groups, durable consumers, at-least-once delivery and low operational weight.
Kafka is the alternative when replay, audit retention or throughput dominate.

Subject scheme:

```text
ordo.events.flow.<flow_id>.<type>
ordo.events.job.<job_id>.<type>
ordo.events.runner.<runner_id>.<type>
ordo.events.system.<type>
ordo.commands.flow.<flow_id>
ordo.commands.job.<job_id>
```

The canonical subject is chosen by aggregate. Event headers carry `flow_id`,
`job_id`, `event_id`, `correlation_id` and `traceparent` so subscribers can
filter without parsing the payload.

Partition key:

- scheduling and flow events: `flow_id`, preserving per-flow order;
- progress and usage events: `job_id`, spreading load across partitions.

A hot flow can still saturate one partition. That is an accepted trade-off;
progress events are sampled and can be routed to a separate subject if needed.

Broker retention is configured per stream. Terminal scheduling events are kept
for audit; progress events have a short TTL. The broker is not the scheduler's
source of truth. The store remains authoritative; the outbox replays
unpublished events and the store's event log is the audit source.

### 8.4 Delivery guarantees

- Publish: at-least-once from the outbox.
- Delivery: at-least-once to consumers.
- Deduplication: by event id within the retention window.
- Ordering: per key only.
- Poison messages: bounded retries, then a dead-letter subject and an alert.
- Backpressure: bounded prefetch, bounded local queues, consumer lag as a
  first-class metric. Terminal events are never dropped; progress events may be
  sampled or dropped under pressure.

### 8.5 What transport must not do

- Assign work or choose a runner.
- Enforce concurrency or cost quotas.
- Interpret the payload.
- Carry credentials.
- Become required for scheduling correctness. If the broker is down, the
  controller still schedules; events queue in the outbox and consumers catch up.

## 9. Agent protocol

### 9.1 Runtime adapter contract

The existing `Runtime` interface is extended with a context that carries
progress and abort:

```cpp
struct RuntimeContext {
    std::function<void(const ProgressEvent&)> progress;
    std::function<bool()> aborted;
};

class Runtime {
public:
    virtual ~Runtime() = default;
    virtual RuntimeResult run(const TaskEnvelope& task, RuntimeContext& context) = 0;
};
```

Adapter obligations:

- Poll `aborted()` and stop cooperatively.
- Report progress at least every 30 seconds while active.
- Enforce the policy it can enforce (turns, wall clock, tools, sandbox).
- Return a result or an error; never throw across the runtime boundary.
- Never write the store and never require credentials in the task envelope.

### 9.2 Cancellation

1. A client sends `CancelFlow` or `CancelJob`.
2. The scheduler marks the job `Canceled` and publishes `job.canceled`.
3. The runner observes the lost lease on its next heartbeat, or receives a
   cancel signal through the transport.
4. The adapter aborts. `ProcessRuntime` sends `SIGTERM`, waits a grace period,
   then sends `SIGKILL`.
5. A late completion is rejected by the epoch check.

The flow is terminally canceled only when all its jobs are terminal.

### 9.3 Heartbeats and progress

- A heartbeat is a lease renewal. It is a command and stays cheap.
- Progress is a semantic observation. It is an event and is sampled.
- A runner that cannot heartbeat must stop the job; otherwise the lease expires
  and the job runs twice.
- Progress events are advisory. They never change job state.

### 9.4 Artifacts

Results are URIs plus optional metadata. The scheduler stores and forwards
references; it never copies large payloads through the event log. The adapter
writes artifacts to the configured store and emits `job.artifact_produced`.

### 9.5 Approval

Human-in-the-loop is a first-class job state:

1. The runtime emits `job.approval_requested`.
2. The scheduler moves the job to `WaitingForApproval` and releases the lease.
3. A client sends `ApproveJob` with `approved`, `actor` and `reason`.
4. The scheduler publishes `job.approval_granted` or `job.approval_denied` and
   requeues or fails the job.
5. `Policy.approval_timeout_seconds` decides what happens when nobody answers.

The decision is audited with the actor identity. In the local profile, identity
is explicit and trusted because the controller is loopback-only; the distributed
profile takes it from the authenticated transport.

### 9.6 Multi-agent collaboration

Three patterns, used for different shapes of work:

| Pattern | Shape | Who decides next | Use when |
| --- | --- | --- | --- |
| DAG dependency | Bounded workflow with known steps | Scheduler | The steps are known at submission |
| Event wait | A job blocks on a fact or condition | Scheduler, on event arrival | Collaboration is open-ended but bounded by a job |
| Long-lived role | A subscriber reacts to events outside any flow | The role itself | Monitoring, aggregation, side effects |

The DAG pattern is orchestration: `depends_on` is data, not a call. The event
wait pattern is choreography inside a bounded job: the job declares what fact it
needs and the scheduler promotes it when that fact arrives. The long-lived role
pattern is for work that has no completion condition and should not be modeled
as a job.

Do not encode a known business workflow purely as subscribers. It becomes
impossible to answer "what runs next?" and "why is this stuck?".

### 9.7 Budgets

`Policy` carries `max_turns`, `wall_seconds` and optional `max_cost_usd`.
Enforcement is split:

- the adapter enforces turns and its own wall clock;
- the scheduler enforces `deadline_at_ms` and cancels on timeout;
- cost is accumulated from `usage` in progress events; exceeding the budget
  publishes `job.budget_exceeded` and cancels the job.

Cost enforcement is post-hoc and may overshoot by one reporting interval. That
is documented rather than presented as a hard guarantee.

## 10. Deployment profiles

The same controller and runner binaries run in both profiles. The differences
are the store and transport adapters, the network bindings and the number of
controller replicas.

### 10.1 Local profile

```text
controller process
  scheduler + SQLite store + outbox + in-process dispatcher
  HTTP API (loopback)

runner process (one or more)
  poll/lease -> worker process per job -> runtime adapter

roles
  in-process subscribers or HTTP pollers
```

No broker. A controller restart recovers flows from SQLite; runners' leases
expire and jobs are retried. This is the smallest deployment that is still
honest about failure.

### 10.2 Distributed profile

```text
controller (single active, standby later)
  Postgres + outbox publisher
        |
        +--> optional broker (NATS JetStream or Kafka) --> external roles
        |
        +<-- HTTP lease, heartbeat, complete <-- runners (many hosts)
                                                   |
                                                   +--> sandboxed workers
```

The first distributed step is Postgres plus remote runners. **A broker is not
required for distributed execution.** Runners still lease over the network, and
external subscribers can poll the controller. The controller code is the same;
only the store adapter and the bind address change. A broker is added later, and
only for event fan-out to external roles.

Runners remain pull-based. If a broker is present, it may notify a runner that
work exists, but the runner still leases against its own free slots. This keeps
capacity and backpressure local and prevents a broker backlog from becoming an
execution stampede.

### 10.3 Scale-out order

1. Local profile: SQLite, outbox, in-process transport.
2. Distributed execution: Postgres, remote runners, single controller. No
   broker.
3. Controller high availability: leader/standby.
4. Event fan-out: optional broker for external subscribers.
5. Partitioned controllers: only if a single active controller is insufficient.
6. Multi-region: future; not designed here.

Each step is independently useful. Skipping steps is how distributed systems
projects fail.

## 11. Failure model

| Failure | Detection | Recovery | Guarantee |
| --- | --- | --- | --- |
| Runner crashes | Lease expires | Job requeued; attempt consumed | At-least-once execution |
| Runner stalls but heartbeats | Deadline / budget | Scheduler cancels; adapter aborts | Bounded wall time |
| Runner returns late | Epoch mismatch | Completion rejected | No stale writes |
| Controller crashes | Process exit | SQLite/Postgres recovery; outbox replay | Committed work survives |
| Broker unavailable | Publish error / lag | Outbox retains events; controller keeps scheduling | Events delayed, not lost |
| Network partition | Heartbeat failures | Lease expires; job may run twice | Idempotency required |
| Duplicate delivery | Repeated event id | Consumer dedup | Effectively-once handling |
| Slow consumer | Lag metric | Bounded queue; drop sampled progress; DLQ | Terminal events preserved |
| Poison event | Repeated handler failure | Retry budget, then DLQ and alert | No infinite retry loop |
| Clock skew | Lease timestamps | Controller time is authoritative for leases | No runner-clock dependence |

## 12. Security

- The local profile binds to loopback and has no authentication. This is a
  development posture, not a deployment posture.
- The distributed profile uses mTLS between controller and runners. When a
  broker is added, it also uses mTLS and subject-level ACLs per role.
- Credentials are never placed in events, task envelopes, logs or artifact
  URLs. The runtime adapter receives only what its sandbox policy allows.
- Artifact URLs are short-lived and redacted from logs.
- Audit events record who submitted, canceled or approved a flow.
- Multi-tenancy is future work. When added, flows and events are namespaced and
  broker ACLs enforce isolation.

## 13. Observability

The event log is the audit trail. Correlation and causation ids link a flow to
its jobs, attempts and external effects.

Metrics:

- scheduler: queue depth, running jobs, claim latency, cap saturation, lease
  expiries, retry rate, deadline cancellations;
- runner: slots used, job duration, heartbeat failures, worker crashes,
  cancellation latency;
- transport: publish latency, outbox lag, consumer lag, duplicate rate,
  dead-letter count;
- agent: turns, tokens, cost, wall time, approval wait time.

Every metric has a bounded label set. Event payloads and credentials are never
used as metric labels.

## 14. Testing

- Unit: contracts, state machine, event serialization and schema versioning,
  quota math, backoff, fencing decisions.
- Integration: in-process transport, loopback HTTP, process runtime, outbox
  publisher against a fake transport.
- Fault injection: duplicate delivery, stale epoch completion, lease expiry,
  broker outage, out-of-order events, slow consumer, controller restart.
- Transport contract tests: every adapter must pass the same suite for
  publish/subscribe, filtering, redelivery, deduplication and ordering per key.
- Distributed-profile tests: Postgres, remote runners and controller failover.
  Broker tests run only when the broker adapter is enabled. These tests are
  opt-in and are not part of the hermetic suite.
- The core contract, scheduler and agent-protocol suites run unchanged against
  both profiles. A profile is not complete until the shared suite passes.
- The default suite stays hermetic: no network outside `127.0.0.1`, no
  credentials, no external broker.

## 15. Legacy event bus

The legacy event bus is not part of this repository. It remains in the separate
legacy dreamgranada project, which xslplan still uses, and is frozen there:

- no new features;
- correctness and security fixes only;
- new Ordo modules never include its headers.

What carries forward is the **semantic model**, not the code: roles declare
interest, publishers do not know subscribers, events are facts. That model is
expressed in the new agent protocol and subscription contracts. The local
profile does not use the legacy bus either; its in-process dispatcher is a new
adapter over the same envelope used by the broker, so a subscriber written for
the local profile can move to the distributed profile without changing its
contract.

Deletion criteria in the legacy project:

1. xslplan no longer includes legacy headers (`roles.hpp`, `event.hpp`,
   `office.hpp`, `bus.hpp`).
2. xslplan runs on the new Flow/Job API.
3. The legacy project is archived or explicitly dropped.

Before deleting it, inventory the legacy tree. Extract a generic utility only if
it is actually used and tested; do not port business abstractions such as
`OfficeCenter` or role masks into Ordo.

This repository started clean: it contains only the new modules and does not
carry the legacy tree. The old project remains available to xslplan until the
migration completes.

## 16. Roadmap

### Phase 1: control-plane hardening

- Add `lease_epoch` to claims, heartbeats and completions.
- Add `SqliteStore` with transactions and restart recovery.
- Add the outbox and a publisher loop.
- Add `EventTransport` and `InProcessTransport`.
- Add `schema_version` and the event catalog.
- Acceptance: stale completion rejected after reclaim; restart recovers flows;
  outbox replay publishes after a simulated crash; all tests stay hermetic.

### Phase 2: agent protocol

- Add `TaskEnvelope`, `ProgressEvent`, artifact metadata and `RuntimeContext`.
- Add progress reporting and cancellation to the runtime interface.
- Add the Claude Code adapter.
- Add the approval state and command.
- Acceptance: a real Claude Code job runs end to end in a sandbox; cancel
  stops it; no credential appears in an event or log.

### Phase 3: distributed execution

- Add `PostgresStore` with the same transaction boundary as `SqliteStore`.
- Add remote runner registration and network leases.
- Keep a single active controller; no broker is required.
- Acceptance: a runner on a second host executes jobs; a controller restart
  recovers state; no duplicate terminal writes.

### Phase 4: high availability and event fan-out

- Add controller leader election or flow partitioning.
- Add the NATS JetStream transport adapter for external event subscribers.
- Acceptance: controller failover; broker outage and recovery; external
  subscriber receives events without affecting scheduling.

### Phase 5: ecosystem

- Codex and dsh adapters.
- xslplan migration to the new API.
- Legacy event bus removed from the new project.

### Phase 6: advanced scheduling

- Event-wait jobs.
- Weighted fair queuing.
- Cost budgets and pre-flight estimates.
- Multi-tenant namespaces.

## 17. Open decisions

1. **Local store**: SQLite from the start, or in-memory until the distributed
   profile? Recommendation: SQLite from the start; in-memory stays for tests.
2. **Broker**: do we need one in the first distributed release? Recommendation:
   no. Add NATS JetStream only when external event fan-out is required; Kafka
   only if replay and audit scale demand it.
3. **Event sourcing**: state as the source of truth with derived events
   (recommended), or events as the source of truth with projections? The first
   is simpler and sufficient; revisit only if replay becomes a core feature.
4. **External subscriptions**: polling, SSE, or broker-only? Recommendation:
   keep polling in the local profile; add SSE only for measured latency needs;
   use the broker in the distributed profile when external fan-out requires it.
5. **Wait-for-event semantics**: subscription lifetime, timeout, at-least-once
   delivery, and what happens if the fact arrives before the wait starts. Needs
   a small spec before implementation.
6. **Multi-controller**: leader election first or partitioning first?
   Recommendation: leader first.
7. **Cost budget**: hard stop on measured usage, or pre-flight estimate as
   well? Recommendation: hard stop on measured usage; estimate is advisory.
8. **Event retention**: per-flow forever, TTL, or separate audit stream?
   Recommendation: separate audit stream with longer retention.
9. **Schema evolution**: additive fields within a major version; breaking
   changes bump `schema_version` and the API version. Confirm the policy.
10. **Legacy deletion date**: tie it to the xslplan migration, not to a date.
11. **Repository packaging**: decided. This repository contains only the new
    modules; the legacy project remains separate for xslplan.

## 18. Appendix: mapping to the current code

| Current area | Target change |
| --- | --- |
| `agent/include/ordo/agent/event.hpp` | Add `schema_version`, `stream_seq`; keep per-flow `seq` |
| `agent/include/ordo/agent/job.hpp` | Add `lease_epoch`, `deadline_at_ms`, `waiting_for` |
| `agent/include/ordo/agent/store.hpp` | Add transaction/outbox API; add `SqliteStore` |
| `agent/src/scheduler.cpp` | Fencing checks; deadline and budget enforcement; event-wait promotion |
| `api/` | Keep HTTP; add transport interfaces for events |
| `controller/` | Add outbox publisher and in-process dispatcher |
| `runner/` | Add `TaskEnvelope`/`RuntimeContext`; progress and cancellation |
| `runner/src/process_runtime.cpp` | Propagate cancel; keep the process boundary |
| `test/unit/` | Fencing, outbox, state-machine and event-schema tests |
| `test/integration/` | Transport contract tests, restart recovery, fault injection |

## 19. Glossary

- **Flow**: a DAG of jobs submitted as one unit.
- **Job**: one scheduled execution of one flow node.
- **Attempt**: one execution of a job. Retries increment it.
- **Lease**: temporary ownership of a running job by a runner.
- **Lease epoch**: fencing token that invalidates stale owners.
- **Event**: an immutable fact about something that happened.
- **Command**: a request to change state, addressed to the controller.
- **Outbox**: store table that makes state changes and event publication
  atomic.
- **Transport**: the replaceable mechanism that moves events and commands.
- **Control plane**: the scheduling authority.
- **Agent protocol**: the contract between the control plane and a harness.