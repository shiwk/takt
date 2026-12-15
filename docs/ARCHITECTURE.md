# Takt architecture

For the target layered design, see [DESIGN.md](DESIGN.md). This document
describes what is implemented today.

The current implementation validates the outer-loop design: a controller
schedules work, runners execute it, and an HTTP contract keeps the two sides
decoupled. It deliberately avoids model calls, production credentials and any
business-specific logic. The result is a small, testable kernel with an
in-memory store for tests, an async transport with explicit timeouts and
retries, and a single-controller SQLite store for crash durability. Real agent
harnesses plug in through Capsule; a distributed store remains later work.

## Scope

In scope:

- Contract types: `Flow`, `Job`, `AgentSpec`, `Policy`, `Event`, `RunnerInfo`.
- A single-process controller: validation, DAG promotion, scheduling, leases,
  retries, cancellation and an event log.
- Stateless runners that poll the controller over HTTP and execute jobs
  through a pluggable `Runtime` interface.
- A fake runtime so the whole scheduler is exercised hermetically.
- An in-memory `StateStore` for tests and an optional single-controller SQLite
  `StateStore` for crash durability (`-DTAKT_ENABLE_SQLITE=ON`).
- A hermetic test suite: contract round-trips, scheduler invariants, async HTTP
  integration, two-runner failover and SQLite recovery.

Out of scope for the current implementation:

- Harness-specific code inside Takt. Claude Code and Codex adapters live in
  Capsule and reach Takt through the Capsule `AgentRuntime` bridge.
- A distributed state store, message queue or object-store artifact backend.
  The controller provides a local artifact API today.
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
                          │  │ async HTTP srv │  │
                          │  └────────────────┘  │
                          └──────────┬───────────┘
                                     │  /v1 over HTTP
                    ┌────────────────┴────────────────┐
                    ▼                                 ▼
           ┌─────────────────┐               ┌─────────────────┐
           │    Runner A     │               │    Runner B     │
           │  Runtime impl   │               │  Runtime impl   │
           └─────────────────┘               └─────────────────┘
```

The controller is a modular monolith: one process, one scheduler mutex and one
async HTTP server. Runners are separate processes (or in-process objects in
tests). No runner holds scheduling state; it only leases jobs, heartbeats them
and reports completion. That split is the seam for a future distributed
deployment.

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
- A job can only be completed by the runner and lease generation that currently
  own a non-expired lease. Each claim receives a fresh `lease_id`; a reclaimed
  job cannot be completed by the previous attempt even if the runner id is
  reused. A repeated completion with the same lease and accepted payload
  returns success without adding events; a conflicting payload is rejected.
- A claim honors the global cap, per-runtime caps, per-model caps and per-flow
  caps. It only considers jobs whose runtime matches the registered runner
  runtime; an empty runner or job runtime accepts any. Candidates are ordered
  by priority, then creation time, then id.
- A failed attempt with budget left is requeued with deterministic exponential
  backoff capped by `maxBackoffMs`. An expired lease is treated the same way:
  reclaimed with the attempt already consumed, or failed once the budget is
  exhausted.
- `submitFlow` is idempotent on `idempotency_key`: a repeated key returns the
  original flow instead of creating a second one.
- Cancellation is terminal. Late completions for canceled or reclaimed jobs
  are rejected.
- Flow creation writes the flow, idempotency key, initial jobs and events in one
  store transaction. Completion promotion, retry-budget scheduling and
  incomplete-flow termination are idempotent and replayed by the ticker, so a
  crash between writes self-heals on restart.
- The flow status is derived from its jobs. A flow is `Running` while any job
  runs, `Queued` while it has only pending work, `Failed` if a job failed,
  `Canceled` if it was canceled, and `Succeeded` when every job succeeded.
- Runners are stateless. If a runner dies, its lease expires and another runner
  can take the job over. Results are stored under `jobs/<job>/<lease>/result.json`
  so the accepted attempt has an immutable artifact key.

## HTTP API

The controller binds the loopback address by default; pass `--host <addr>` to
bind another interface. All responses are JSON.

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
| `POST` | `/v1/runners/{id}/lease` | `{"slots":N}`; returns `{"jobs":[...]}` including each job's `lease_id` |
| `POST` | `/v1/jobs/{id}/heartbeat` | `{"runner_id":"...","lease_id":"..."}`; extends the job lease |
| `POST` | `/v1/jobs/{id}/complete` | `{"runner_id":"...","lease_id":"...","success":true,"result_uri":"...","error":"..."}` |
| `PUT` | `/v1/artifacts/{key}` | Raw artifact bytes; returns `{"uri":"artifact://key"}` |
| `GET` | `/v1/artifacts/{key}` | Raw artifact bytes |

Malformed JSON, missing required fields and invalid values return `400`.
Unknown flows, jobs and runners return `404`. Stale leases, duplicate
completions and terminal-flow cancellation return `409`.

### Transport and failure handling

Both sides use Boost.Asio and Boost.Beast asynchronously; no scheduler or
runner thread blocks on a socket.

- **Server.** `HttpServer` runs `accept`, `read` and `write` on an
  `io_context` (two I/O threads by default). Each connection has its own
  session, parser, keep-alive loop and read/write/idle timeouts. Requests are
  capped at 1 MiB and connections at 256. Parsed requests are dispatched to a
  bounded handler pool; the default is one handler thread, which preserves the
  scheduler's single-writer contract while leaving the I/O threads free. A
  slow or partial client therefore cannot stall other clients or scheduling.
- **Client.** `AsyncHttpClient` serializes calls per client on a strand and
  reuses a keep-alive connection. One timeout covers resolve, connect, write
  and read, so a hung peer always resolves to an error. It does not retry;
  retry policy belongs to the caller, which knows whether a request is
  idempotent.
- **Runner retries.** Registration retries indefinitely with exponential
  backoff (50 ms to 2 s). `start()` waits up to 5 s for the first successful
  registration so co-launched processes are deterministic, then returns and
  leaves the retry loop running; an unavailable controller is not fatal. Lease
  polling backs off on transport or non-200 responses, and a `404` makes the
  runner re-register before polling again. Job heartbeats run at one third of
  the lease duration; three consecutive failures or a `409` mark the lease
  lost, abort the runtime and suppress completion so a reclaimed job cannot be
  overwritten. Completion reports retry five times with backoff (100 ms to
  5 s); `200`, `404` and `409` are terminal.
- **Controller recovery.** With `--store sqlite --db <path>`, the scheduler
  state, jobs, event log and runner registrations survive a restart. A new
  controller reconstructs its schedules from the store; expired leases are
  reclaimed by the normal scheduler path.
- **Artifacts.** With `--artifact-dir <path>`, the controller owns durable
  artifact storage. Artifact writes are write-once: re-uploading identical
  bytes succeeds, different bytes at the same key return `409`. PUT responses
  include the SHA-256 and size of the stored bytes; a completion that reports
  them is verified against the stored artifact before it is accepted. When
  `--artifact-retention-seconds` is set, the controller periodically deletes
  unreferenced artifacts older than the window and stale upload temporaries.
  Result uploads are bounded by the remaining lease time. Runners upload
  Capsule results through the artifact API and download `artifact://` prompts
  to the configured prompt directory before execution. Docker mode mounts that directory read-only into the container and
  passes the container path to the worker.
  Agents never receive object-store credentials. The backend is a filesystem
  directory today; the HTTP artifact contract is the seam for an object-store
  adapter.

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

The runner registers on `start`, then polls for work asynchronously,
heartbeats while executing and reports completion. Each job session owns its
own control-plane client, heartbeat timer and retry timer, so one job's network
delay does not block the poll loop or sibling jobs. The runner stops polling
and aborts work when the controller reports a lost lease, and it never reports
completion after a heartbeat failure threshold or a stop request.

## Build and test

The reference toolchain is GCC 11, CMake 3.31 and Boost 1.89. macOS with
Homebrew Boost is also supported.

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
| `TaktClientTest` | Flow construction, submit/wait, failure propagation and artifact upload/download through the SDK client |
| `ContractsTest` | JSON round-trips for policy, agent, job, flow, event and submit request; malformed input; empty/duplicate ids, missing dependency, cycles, unknown agent |
| `SchedulerTest` | DAG promotion, all four concurrency caps, priority, backoff, retry exhaustion, lease reclaim and expiry, stale-lease completion rejection, duplicate completion, idempotency, cancellation, event cursor |
| `HttpTest` | Health, submit/query/lease/heartbeat/complete/events, stale `409`, malformed `400/404`, cancellation, list endpoints, artifact upload/download and path traversal rejection, and a partial request that does not block other clients |
| `AsyncHttpTest` | Empty-host loopback binding, keep-alive reuse, request timeout enforcement, and stale timeout callbacks not poisoning the next request |
| `TwoRunnerTest` | Runtime advertisement in runner registration; global cap across two in-process runners; one runner stops, its lease expires, the other takes over exactly once |
| `RunnerSlotsTest` | `slots` jobs execute concurrently; the process runtime runs a job in a child process; stopping the runner terminates a running child; child job failures and a missing worker are reported without crashing the runner |
| `ProcessRuntimeTest` | `Policy.wallSeconds` terminates a hanging worker directly and through a submitted flow, then reports the wall-clock limit |
| `RunnerResilienceTest` | Empty-host loopback resolution, registration retries until the controller accepts, and a `404` lease response triggers re-registration |
| `ArtifactIntegrationTest` | Controller artifact round-trip and runner materialization of an `artifact://` prompt before execution |
| `SqliteStoreTest` | Flow/job/event/runner persistence across reopen, atomic flow-bundle rollback, conditional lease operations, expired-lease reclaim, completion replay, idempotency keys, a scheduler on the SQLite store, and controller recovery after restart |

66 hermetic tests by default; 76 with `-DTAKT_ENABLE_SQLITE=ON`, 79 with
`-DTAKT_WITH_CAPSULE=ON`, and 90 with both.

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
- No authentication or TLS; binding a non-loopback host is the operator's
  responsibility.
- One scheduler mutex; fine for a single controller, not for a multi-controller
  deployment.
- The built-in `ProcessRuntime` enforces `Policy.wallSeconds`. A custom
  in-process runtime that ignores the abort callback can still outlive its
  lease.
- The controller still runs scheduling through one handler thread by design.
  Raising `ServerOptions::handlerThreads` without an external serialization
  layer would break the single-writer invariant.
- Artifact storage is a controller-local directory. It is durable only when the
  operator mounts a persistent volume; an object-store backend is not built in.
- No parent/child job spawning yet, although `Job::parentJobId` and
  `Policy::maxChildren`/`maxDepth` are reserved.

Planned order:

1. Durable, multi-controller/queue deployment with leader isolation.
2. Turn-budget enforcement inside harness adapters.
3. Artifact resolution and retention policy.
4. Additional harness adapters on the Capsule side.
5. Application integration against a pinned release.