# Takt architecture

For the target layered design, see [DESIGN.md](DESIGN.md). This document
describes what is implemented today.

The current implementation validates the outer-loop design: a controller
schedules work, runners execute it, and an HTTP contract keeps the two sides
decoupled. It deliberately avoids model calls, production credentials and any
xslplan business logic. The result is a small, testable kernel with an
in-memory store for tests and a single-controller SQLite store for crash
durability. Real agent runtimes and a distributed store remain later work.

## Scope

In scope:

- Contract types: `Flow`, `Job`, `AgentSpec`, `Policy`, `Event`, `RunnerInfo`.
- A single-process controller: validation, DAG promotion, scheduling, leases,
  retries, cancellation and an event log.
- Stateless runners that poll the controller over loopback HTTP and execute jobs
  through a pluggable `Runtime` interface.
- A fake runtime so the whole scheduler is exercised hermetically.
- An in-memory `StateStore` for tests and an optional single-controller SQLite
  `StateStore` for crash durability (`-DTAKT_ENABLE_SQLITE=ON`).
- A hermetic test suite: contract round-trips, scheduler invariants, HTTP
  integration, two-runner failover and SQLite recovery.

Out of scope for the current implementation:

- Real model or CLI harness adapters (Claude Code, Codex, dsh).
- A distributed state store, message queue or artifact store.
- Authentication, TLS, multi-host discovery.
- Windows support.

## Architecture

```text
            submit / query / cancel
 client ─────────────────────────────┐
                                     ▼
                          ┌──────────────────────┐
                          │      Controller      │
                          │  ┌────────────────┐  │
                          │  │   Scheduler    │  │
                          │  │  lease/retry   │  │
                          │  │  DAG promotion │  │
                          │  └───────┬────────┘  │
                          │          │           │
                          │  ┌───────▼────────┐  │
                          │  │  StateStore    │  │  in-memory or SQLite
                          │  └────────────────┘  │
                          │  ┌────────────────┐  │
                          │  │  HTTP server   │  │
                          │  └────────────────┘  │
                          └──────────┬───────────┘
                                     │  /v1 over loopback HTTP
                    ┌────────────────┴────────────────┐
                    ▼                                 ▼
           ┌─────────────────┐               ┌─────────────────┐
           │    Runner A     │               │    Runner B     │
           │  Runtime impl   │               │  Runtime impl   │
           └─────────────────┘               └─────────────────┘
```

The controller is a modular monolith: one process, one scheduler mutex and one
HTTP server. Runners are separate processes (or in-process objects in tests).
No runner holds scheduling state; it only leases jobs, heartbeats them and
reports completion. That split is the seam for a future distributed deployment.

## Contracts

All JSON uses snake_case field names.

### AgentSpec and Policy

```json
{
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
}
```

`promptRef` and `inputUri` are opaque URIs. The controller does not fetch them;
the runtime adapter decides how to resolve them.

### Flow and FlowNode

A flow is a DAG. Nodes with no `depends_on` start queued; the rest stay blocked
until all dependencies succeed. `max_concurrency` on the flow caps concurrently
running jobs in that flow; `priority` is higher-is-first; `max_attempts`
overrides the scheduler default per node.

### Job lifecycle

```text
Blocked ──deps succeed──▶ Queued ──lease──▶ Running ──success──▶ Succeeded
                             ▲                  │
                             └──retry/backoff───┤ failure with budget left
                                                └──exhausted──▶ Failed
Queued | Blocked | Running ──cancel──▶ Canceled
```

`Blocked` jobs are canceled when a dependency fails or is canceled.

### Event

Events follow a CloudEvents-like envelope and are appended to a per-flow log:

```json
{
  "specversion": "1.0",
  "seq": 7,
  "id": "evt_...",
  "source": "takt/controller",
  "type": "job.succeeded",
  "subject": "jobs/job_...",
  "time_ms": 1700000000000,
  "flow_id": "flow_...",
  "job_id": "job_...",
  "correlation_id": "flow_...",
  "causation_id": "",
  "traceparent": "",
  "data": {"result_uri": "artifact://..."}
}
```

Events currently emitted: `flow.submitted`, `flow.queued`, `flow.running`,
`flow.succeeded`, `flow.failed`, `flow.canceled`, `job.queued`, `job.started`,
`job.succeeded`, `job.failed`, `job.retry_scheduled`, `job.lease_expired`,
`job.canceled`.

## Scheduler invariants

- One mutex serializes every scheduler mutation. Store operations that must be
  atomic under concurrency are expressed as `tryMarkRunning`, `tryCompleteJob`,
  `tryHeartbeatJob` and `tryReclaimExpired`.
- A job can only be completed by the runner that currently owns a non-expired
  lease. Duplicate or stale completions return `409`.
- A claim honors the global cap, per-runtime caps, per-model caps and per-flow
  caps. Candidates are ordered by priority, then creation time, then id.
- A failed attempt with budget left is requeued with deterministic exponential
  backoff capped by `maxBackoffMs`. An expired lease is treated the same way:
  reclaimed with the attempt already consumed, or failed once the budget is
  exhausted.
- `submitFlow` is idempotent on `idempotency_key`: a repeated key returns the
  original flow instead of creating a second one.
- Cancellation is terminal. Late completions for canceled or reclaimed jobs
  are rejected.
- The flow status is derived from its jobs. A flow is `Running` while any job
  runs, `Queued` while it has only pending work, `Failed` if a job failed,
  `Canceled` if it was canceled, and `Succeeded` when every job succeeded.
- Runners are stateless. If a runner dies, its lease expires and another runner
  can take the job over.

## HTTP API

The controller binds `127.0.0.1` today. All responses are JSON.

| Method | Path | Purpose |
| --- | --- | --- |
| `GET` | `/v1/health` | Liveness and counts: `{"status":"ok","jobs":N,"agents":N,"runners":N}` |
| `GET` | `/v1/agents` | `{"agents":[...]}` |
| `POST` | `/v1/flows` | Submit `{"idempotency_key":"...","flow":{...},"agents":[...]}`; returns `201` and the flow |
| `GET` | `/v1/flows/{id}` | `{"flow":{...},"jobs":[...]}` |
| `GET` | `/v1/flows/{id}/events?after=N` | `{"events":[...]}` with `seq > N` |
| `POST` | `/v1/flows/{id}/cancel` | Cancel; `409` if already terminal |
| `POST` | `/v1/runners/register` | `{"id":"...","slots":N,"runtime":"..."}`; upserts |
| `GET` | `/v1/runners` | `{"runners":[...]}` |
| `POST` | `/v1/runners/{id}/heartbeat` | Keep the runner registration fresh |
| `POST` | `/v1/runners/{id}/lease` | `{"slots":N}`; returns `{"jobs":[...]}` |
| `POST` | `/v1/jobs/{id}/heartbeat` | `{"runner_id":"..."}`; extends the job lease |
| `POST` | `/v1/jobs/{id}/complete` | `{"runner_id":"...","success":true,"result_uri":"...","error":"..."}` |

Malformed JSON, missing required fields and invalid values return `400`.
Unknown flows, jobs and runners return `404`. Stale leases, duplicate
completions and terminal-flow cancellation return `409`.

## Runners and runtimes

A runtime implements:

```cpp
struct RuntimeResult {
    bool success = false;
    std::string resultUri;
    std::string error;
};

class Runtime {
public:
    using AbortFn = std::function<bool()>;
    virtual RuntimeResult run(const agent::Job& job, const AbortFn& aborted) = 0;
};
```

The `AbortFn` returns true when the runner is stopping or has lost its lease.
Long-running runtimes should poll it and stop cooperatively.

`FakeRuntime` interprets `input_uri` as a directive:

| URI | Behaviour |
| --- | --- |
| `fake://ok` | succeed immediately |
| `fake://fail` | fail immediately |
| `fake://sleep/<ms>` | sleep, then succeed |
| `fake://sleep-fail/<ms>` | sleep, then fail |

It writes result URI `artifact://<flow_id>/<job_id>/result` on success.

### Runner concurrency and process isolation

`Runner::Config::slots` is the maximum number of jobs the runner executes at
the same time. The poll loop only leases free slots, so the controller's
running-job count matches real executing work. Each job runs on its own worker
thread; with `ProcessRuntime`, each thread also gets its own OS process, so a
crash or hang cannot take down the runner or a sibling job.

`ProcessRuntime` spawns the `takt_job_worker` executable with a job file and
a result file, then waits for the child. The worker publishes the result
atomically by renaming a temporary file. The child inherits only `PATH`, `HOME`,
`TMPDIR`, `LANG` and `LC_ALL`, so application credentials are not passed
through by default. On abort (runner stopping or lease lost), the runner sends
`SIGTERM`, waits `terminateGraceMs`, then sends `SIGKILL`.

`takt_runner_app` uses `ProcessRuntime` by default and resolves the worker
next to its own binary; `--worker <path>` overrides it. In-process runtimes such
as `FakeRuntime` remain available for fast tests.

The runner registers on `start`, polls for work, heartbeats while executing and
reports completion. It stops polling and skips completion when the controller
reports a lost lease, so a reclaimed job cannot be overwritten by a stale
runner.

## Build and test

The supported toolchain is the `xslplan-dev:latest` container (GCC 11, CMake
3.31, Boost 1.89). The host macOS toolchain is not supported.

```bash
# from the repository root
./scripts/build.sh                 # configure and build into /tmp/build
./scripts/test.sh                  # hermetic CTest run under env -i
./scripts/test.sh --output-on-failure

# run a subset
/tmp/build/takt_tests --gtest_filter=SchedulerTest.*
```

The hermetic suite does not use the network outside `127.0.0.1`, credentials
or environment variables.

## Test inventory

| Suite | Coverage |
| --- | --- |
| `ContractsTest` | JSON round-trips for policy, agent, job, flow, event and submit request; malformed input; empty/duplicate ids, missing dependency, cycles, unknown agent |
| `SchedulerTest` | DAG promotion, all four concurrency caps, priority, backoff, retry exhaustion, lease reclaim and expiry, duplicate completion, idempotency, cancellation, event cursor |
| `HttpTest` | Health, submit/query/lease/heartbeat/complete/events, stale `409`, malformed `400/404`, cancellation, list endpoints |
| `TwoRunnerTest` | Runtime advertisement in runner registration; global cap across two in-process runners; one runner stops, its lease expires, the other takes over exactly once |
| `RunnerSlotsTest` | `slots` jobs execute concurrently; the process runtime runs a job in a child process; stopping the runner terminates a running child; child job failures and a missing worker are reported without crashing the runner |
| `SqliteStoreTest` | Flow/job/event/runner persistence across reopen, conditional lease operations, expired-lease reclaim, idempotency keys and a scheduler running on the SQLite store |

44 hermetic tests by default; 49 with `-DTAKT_ENABLE_SQLITE=ON`.

## Distribution readiness

The current code keeps the seams needed to move the controller and runners onto
separate machines without changing the contracts:

- **Stateless runners.** The only runner state is its id and in-flight work.
- **URI-based payloads.** Inputs and results are URIs, not local paths.
- **Leases and heartbeats.** Ownership already expires and is reclaimed, which
  is the failure model of a distributed scheduler.
- **Idempotency.** Flow submission and job completion have explicit keys and
  duplicate rejection.
- **At-least-once execution.** A reclaimed job may run twice; runtimes must be
  idempotent or tolerate retries.
- **Versioned HTTP API.** Everything lives under `/v1`.
- **Trace fields.** Events carry `correlation_id`, `causation_id` and a
  `traceparent` slot for future propagation.
- **Store abstraction.** `StateStore` is the single persistence boundary.
  Replacing `InMemoryStore` with SQLite or Postgres does not touch scheduling
  logic.
- **Clock abstraction.** Scheduler and controller take a `Clock`, so lease and
  backoff tests are deterministic.

SQLite is a single-controller durability adapter, not a distributed store. The
next step for distribution is a shared `StateStore` with multi-controller
leader isolation or a queue-backed claim path, then multiple controller
replicas behind that store. The HTTP contract and runner behaviour stay
unchanged.

## Limitations and next steps

Known limitations:

- SQLite is single-controller; there is no multi-controller leader election or
  shared-store coordination yet.
- Loopback-only HTTP, no auth or TLS.
- One scheduler mutex; fine for a single controller, not for a multi-controller
  deployment.
- A child process that hangs while its lease is still being renewed is not
  killed; `Policy.wallSeconds` is recorded but not enforced yet.
- The controller HTTP server handles one connection at a time, which is fine
  for a small runner fleet but is a throughput limit today.
- No artifact resolution: URI strings are passed through untouched.
- No parent/child job spawning yet, although `Job::parentJobId` and
  `Policy::maxChildren`/`maxDepth` are reserved.

Planned order:

1. Claude Code runtime adapter (headless JSON stream, container sandbox,
   wall-clock and turn budgets).
2. Codex CLI adapter (Apache-2.0).
3. dsh adapter (experimental; JSON-RPC profile).
4. Durable store and multi-controller/queue deployment.
5. xslplan integration against a pinned release.