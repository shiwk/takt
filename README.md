# Takt

Takt is a scheduling kernel for multi-agent systems. It owns the outer loop —
flows, jobs, leases, retries, concurrency budgets, cancellation and an event log
— and leaves the inner model/tool loop to the agent harness it launches.

The framework is deliberately independent of any single business scenario.
Agent harnesses (Claude Code, Codex, dsh, or a local fake) plug in through a
small `Runtime` interface; a controller schedules work and runners execute it
over a versioned HTTP contract.

## Status

The current implementation is a working, hermetic prototype:

- A modular-monolith controller (scheduler + in-memory or SQLite store + async
  HTTP server).
- Contract types: `Flow`, `Job`, `AgentSpec`, `Policy`, `Event`.
- Stateless runners with async keep-alive control-plane I/O, lease heartbeats
  and reclaim, `slots` concurrent jobs, each in its own worker process, and a
  fake runtime.
- Timeouts, exponential-backoff retries and recovery at every network boundary:
  runner registration, lease polling, job heartbeats and completion reporting.
- An optional single-controller SQLite `StateStore` adapter for crash-durable
  flow, job, event and runner state (`-DTAKT_ENABLE_SQLITE=ON`); the controller
  recovers its schedules from the store on restart.
- An optional Capsule `AgentRuntime` adapter for the runner
  (`-DTAKT_WITH_CAPSULE=ON -DTAKT_CAPSULE_DIR=/path/to/capsule`).
- A standalone C++ client SDK under `sdk/` for submitting flows, waiting for
  results and transferring artifacts.
- Trusted usage accounting separated from completion receipts: per-attempt
  dispatch and usage records in memory and SQLite, late/duplicate/conflict
  handling, flow usage summaries and detail through the public SDK.
- 137 hermetic tests by default; 159 with SQLite, 182 with Capsule, and 208 with
  both, covering contracts, scheduling, named flow inputs/outputs, async HTTP,
  runner concurrency, registration/lease recovery, wall-clock termination,
  two-runner failover, store recovery, task envelopes, the Capsule bridge and
  usage accounting. Four additional Docker tests run against a real daemon when
  `TAKT_TEST_DOCKER=1`; otherwise they skip.

See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for the architecture, contracts,
API, scheduler invariants and limitations. See
[docs/DESIGN.md](docs/DESIGN.md) for the target layered event-driven design
(draft).

## Layout

```text
agent/              contracts, validation, in-memory/SQLite stores, scheduler
api/                async HTTP server and keep-alive client (Boost.Beast)
controller/         controller process and HTTP routes
runner/             runner loop, runtime interface, fake and process runtimes,
                    takt_job_worker (one process per executing job)
test/unit/          contracts, scheduler and SQLite store tests
test/integration/   HTTP, runner concurrency and two-runner tests
scripts/            build.sh, test.sh
docs/               architecture and design notes
```

## Build and test

The first version is hermetic and was built and tested on macOS with Homebrew
Boost. A Linux container with CMake, GCC/Clang and Boost is also supported; the
SQLite profile additionally requires sqlite3 development headers.

```bash
./scripts/build.sh
./scripts/test.sh
./scripts/test.sh --output-on-failure

# Optional durable SQLite StateStore (requires sqlite3 development headers)
./scripts/build.sh -DTAKT_ENABLE_SQLITE=ON

# Run with durable controller state
/tmp/build/takt_controller --port 18080 --store sqlite --db /var/lib/takt/takt.db \
  --artifact-dir /var/lib/takt/artifacts

# Optional Capsule AgentRuntime adapter
./scripts/build.sh -DTAKT_WITH_CAPSULE=ON \
  -DTAKT_CAPSULE_DIR=/path/to/capsule

# Standalone client SDK
cmake -S sdk -B /tmp/takt-sdk && cmake --build /tmp/takt-sdk
```

Both scripts default to `/tmp/build`; set `BUILD_DIR` to override.

## Capsule integration

When `TAKT_WITH_CAPSULE=ON`, `runner/src/capsule_runtime.cpp` provides
`CapsuleRuntime`, a `takt::runner::Runtime` backed by a
`capsule::sdk::AgentRuntime`. It maps the whole Takt job to Capsule's
`AgentTask`, carries `prompt_ref` and the full `Policy` into Capsule's
`AgentSpec`, passes the abort callback as the cancellation signal, and stores a
successful `AgentResult.output_json` in the configured Capsule
`ArtifactStore` as `jobs/<job-id>/<lease-id>/result.json`.

The default artifact store is the controller: the runner uploads results to
the controller's `/v1/artifacts/...` API, and `artifact://` input prompts are
downloaded before execution. Start the controller with
`--artifact-dir <path>` to enable it. Use
`--artifact-store filesystem --capsule-artifact-dir <path>` only for local
debugging.

The runner CLI now selects the runtime with `--runtime`:

```bash
# stdin/stdout harness worker; the worker receives the Takt job JSON on stdin
./takt_runner_app --controller-port 18080 \
  --runtime capsule \
  --capsule-worker /path/to/capsule/adapters/claude_code/claude_worker.py \
```

`--runtime process` is the default. `--runtime fake` uses the in-process fake
runtime. A Capsule worker must read the job JSON from stdin and write the
agent output JSON to stdout; Capsule stores that output as
`jobs/<job-id>/<lease-id>/result.json`.

The Capsule repository ships `adapters/claude_code/claude_worker.py` as the
original Claude Code harness worker and `claude_experiment_worker.py` as the
R8 hardened experiment worker (`--model`, `--max-turns`, no tools, no
fallback, trusted usage sidecar). Both use the operator's existing login/token
plan and never read credentials. Trusted sidecar collection is off by default
and requires the explicit runner switch `--capsule-trusted-metering`; test the
protocol without a billable model call with `CAPSULE_CLAUDE_DRY_RUN=1`.

Capsule also provides a Docker container sandbox:

```bash
./takt_runner_app --controller-port 18080 \
  --runtime capsule \
  --capsule-sandbox docker \
  --capsule-image <image> \
  --capsule-worker /path/inside/container/worker \
  --capsule-mount /host/capsule:/capsule:ro \
  --capsule-container-workdir /workspace \
```

Docker mode uses `--network none`, a read-only root filesystem, tmpfs `/tmp`,
`--cap-drop ALL`, `no-new-privileges`, pids/memory/CPU limits and explicit
bind mounts. The runner materializes `artifact://` prompts under
`--prompt-dir` and mounts that directory read-only at
`--capsule-prompt-dir` (default `/takt-input`), so the container worker can
read the task input. Additional options: `--capsule-mount`,
`--capsule-network`, `--capsule-memory`, `--capsule-cpus`, `--capsule-user`.

## Usage accounting

Attempts are recorded when a lease is issued, independently of completion.
Trusted runtime usage is reported separately to `POST /v1/jobs/{jobId}/usage`
and queried with `GET /v1/flows/{flowId}/usage` (public SDK:
`Client::reportUsage` and `Client::flowUsage`). Unknown usage is explicit;
late reports for completed attempts are accepted; exact duplicates are
deduplicated and conflicting reports are preserved and flagged without
changing the adopted business result. Disable runner reporting with
`takt_runner_app --no-usage-reporting` or `Runner::Config::reportUsage=false`;
the attempt denominator remains and usage is reported unavailable.

The offline E01/E02 accounting drill uses the public SDK, controller, runner
and Capsule adapter. The R8 controlled-execution/metering and single-event
collaboration pilot live in `examples/e04/` (offline simulated CLI; see
`examples/e04/README.md`):

```bash
/tmp/takt-build/takt_usage_demo --scenario e01
/tmp/takt-build/takt_usage_demo --scenario e02
/tmp/takt-build/takt_usage_bench --attempts 300 --pairs 3
```

## Running the demo

```bash
/tmp/build/takt_controller --port 18080 --max-concurrency 2 &
/tmp/build/takt_runner_app --controller-port 18080 --runtime fake --slots 2 &

curl -s -X POST localhost:18080/v1/flows -d '{
  "flow": {"name": "demo", "nodes": [
    {"id": "a", "agent_id": "worker", "input_uri": "fake://ok"},
    {"id": "b", "agent_id": "worker", "depends_on": ["a"], "input_uri": "fake://ok"}
  ]},
  "agents": [{"id": "worker", "runtime": "fake", "model": "model"}]
}'
```

The runner starts one `takt_job_worker` process per executing job; `--slots`
caps how many run at the same time. The controller binds loopback by default;
use `--host <addr>` and `--controller-host <host>` to move the two processes
onto different interfaces.

## License

Apache-2.0. See [LICENSE](LICENSE).