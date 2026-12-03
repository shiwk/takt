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

- A modular-monolith controller (scheduler + in-memory or SQLite store + HTTP
  server).
- Contract types: `Flow`, `Job`, `AgentSpec`, `Policy`, `Event`.
- Stateless runners with lease heartbeats and reclaim, `slots` concurrent jobs,
  each in its own worker process, and a fake runtime.
- An optional single-controller SQLite `StateStore` adapter for crash-durable
  flow, job, event and runner state (`-DTAKT_ENABLE_SQLITE=ON`).
- An optional Capsule `AgentRuntime` adapter for the runner
  (`-DTAKT_WITH_CAPSULE=ON -DTAKT_CAPSULE_DIR=/path/to/capsule`).
- 44 hermetic tests by default; 49 with SQLite, 47 with Capsule, and 52 with
  both, covering contracts, scheduling, HTTP, runner concurrency, two-runner
  failover, store recovery and the Capsule bridge.

This repository contains only the new scheduling kernel. The legacy event-bus
implementation remains in the separate legacy project while xslplan migrates;
new modules never depend on it.

See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for the architecture, contracts,
API, scheduler invariants and limitations. See
[docs/DESIGN.md](docs/DESIGN.md) for the target layered event-driven design
(draft).

## Layout

```text
agent/              contracts, validation, in-memory/SQLite stores, scheduler
api/                HTTP server/client (Boost.Beast)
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
Boost. The `xslplan-dev:latest` container path is also supported; the SQLite
profile additionally requires sqlite3 development headers.

```bash
./scripts/build.sh
./scripts/test.sh
./scripts/test.sh --output-on-failure

# Optional durable SQLite StateStore (requires sqlite3 development headers)
./scripts/build.sh -DTAKT_ENABLE_SQLITE=ON

# Optional Capsule AgentRuntime adapter
./scripts/build.sh -DTAKT_WITH_CAPSULE=ON \
  -DTAKT_CAPSULE_DIR=/Users/kk/workspace/dev/capsule
```

Both scripts default to `/tmp/build`; set `BUILD_DIR` to override.

## Capsule integration

When `TAKT_WITH_CAPSULE=ON`, `runner/src/capsule_runtime.cpp` provides
`CapsuleRuntime`, a `takt::runner::Runtime` backed by a
`capsule::sdk::AgentRuntime`. It maps the whole Takt job to Capsule's
`AgentTask`, carries `prompt_ref` and the full `Policy` into Capsule's
`AgentSpec`, passes the abort callback as the cancellation signal, and stores a
successful `AgentResult.output_json` in the configured Capsule
`ArtifactStore` as `jobs/<job-id>/result.json`.

The runner CLI now selects the runtime with `--runtime`:

```bash
# stdin/stdout harness worker; the worker receives the Takt job JSON on stdin
./takt_runner_app --controller-port 18080 \
  --runtime capsule \
  --capsule-worker /path/to/capsule/adapters/claude_code/claude_worker.py \
  --capsule-artifact-dir /var/lib/takt/artifacts
```

`--runtime process` is the default. `--runtime fake` uses the in-process fake
runtime. A Capsule worker must read the job JSON from stdin and write the
agent output JSON to stdout; Capsule stores that output as
`jobs/<job-id>/result.json`.

The Capsule repository ships `adapters/claude_code/claude_worker.py` as a real
Claude Code harness worker. It uses the operator's existing Claude Code
login/token plan and never reads credentials. Test the protocol without a
billable model call with `CAPSULE_CLAUDE_DRY_RUN=1`.

## Running the demo

```bash
/tmp/build/takt_controller --port 18080 --max-concurrency 2 &
/tmp/build/takt_runner_app --controller-port 18080 --slots 2 &

curl -s -X POST localhost:18080/v1/flows -d '{
  "flow": {"name": "demo", "nodes": [
    {"id": "a", "agent_id": "worker", "input_uri": "fake://ok"},
    {"id": "b", "agent_id": "worker", "depends_on": ["a"], "input_uri": "fake://ok"}
  ]},
  "agents": [{"id": "worker", "runtime": "fake", "model": "model"}]
}'
```

The runner starts one `takt_job_worker` process per executing job; `--slots`
caps how many run at the same time.

## License

Apache-2.0. See [LICENSE](LICENSE).