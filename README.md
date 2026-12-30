# NOX Agent Framework

[![CI](https://github.com/BozhidarRadev/nox-agent-framework/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/BozhidarRadev/nox-agent-framework/actions/workflows/ci.yml)

NOX Agent Framework is a small Python runtime for building reliable autonomous multi-agent systems. It provides agent lifecycle management, in-process orchestration, event routing, heartbeats, bounded recovery, structured logging, and health reporting without requiring paid APIs or a distributed control plane.

The current published release is `0.2.0`. The project has no published PyPI package, external contributors, or production dependents yet.

## The problem

Independent engineers often assemble agent loops from ad-hoc scripts. Those scripts usually lack a shared lifecycle, failure isolation, duplicate-run protection, and a consistent health model. When one worker hangs or crashes, the rest of the process becomes difficult to reason about.

This framework supplies the operational core those systems need, while leaving domain logic in user-defined agents.

## Who should use it

- Engineers building local or single-process multi-agent workflows
- Developers who want explicit start, pause, resume, and shutdown behavior
- Teams that need retries, heartbeats, and health summaries before adding queues or clusters

It is not a hosted agent platform, a model SDK, or a distributed scheduler.

## Key capabilities

- Standard `Agent` interface with `setup`, `run_once`, `on_event`, `handle_task`, and `teardown`
- Agent registration and lifecycle states: created, starting, running, paused, recovering, failed, stopping, stopped
- Concurrent orchestration with failure isolation
- Event-driven communication with topic and wildcard routing
- Interval execution, one-shot tasks, and dependency checks
- Heartbeat monitoring and health summaries
- Bounded retries, exponential backoff, and restart budgets
- Duplicate cycle and task protection
- Single-instance file locking
- Structured JSON logging with secret-field redaction
- Runtime metrics: cycle counts, durations, successes, failures, restarts
- Optional notification adapters, including Telegram credentials loaded from the environment
- SQLite busy/locked retry helper

## Architecture

```mermaid
flowchart TB
    CLI[CLI / application] --> Orchestrator
    Orchestrator --> Registry[Agent registry]
    Orchestrator --> Runtime[Per-agent runtime loops]
    Runtime --> AgentA[Agent A]
    Runtime --> AgentB[Agent B]
    Runtime --> AgentC[Agent C]
    Orchestrator --> Events[Event bus]
    AgentA --> Events
    AgentB --> Events
    Events --> AgentC
    Orchestrator --> Heartbeats[Heartbeat monitor]
    Orchestrator --> Health[Health summaries]
    Orchestrator --> Metrics[Metrics registry]
    Orchestrator --> Notify[Optional notifiers]
    Orchestrator --> Lock[Instance lock]
```

Each agent runs in its own asyncio task. A cycle failure is recorded, optionally recovered with backoff, and isolated after the restart budget is exhausted. Other agents continue running.

```mermaid
stateDiagram-v2
    [*] --> created
    created --> starting
    starting --> running
    starting --> failed
    running --> paused
    paused --> running
    running --> recovering
    recovering --> running
    recovering --> failed
    running --> failed
    running --> stopping
    paused --> stopping
    failed --> stopping
    stopping --> stopped
    stopped --> starting
```

## Installation

Python 3.11 or newer is required. The core package has no mandatory third-party dependencies.

Install the published GitHub release:

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install "nox-agent-framework @ git+https://github.com/BozhidarRadev/nox-agent-framework.git@v0.2.0"
```

For local development from a clone:

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -e .
```

For development tools:

```bash
python -m pip install -e ".[dev]"
```

On Windows PowerShell:

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
python -m pip install -e .
```

## Quick start

```python
import asyncio
from nox_agent import Agent, AgentContext, Orchestrator, RuntimeConfig

class ClockAgent(Agent):
    name = "clock"
    interval_seconds = 0.5

    async def run_once(self, ctx: AgentContext) -> str:
        ctx.logger.info("tick", cycle=ctx.cycle)
        return "tick"

async def main() -> None:
    orchestrator = Orchestrator(RuntimeConfig(log_json=False))
    orchestrator.register(ClockAgent())
    await orchestrator.start()
    await asyncio.sleep(1.5)
    print(orchestrator.health()["status"])
    await orchestrator.stop()

asyncio.run(main())
```

Run a bundled example after installation from the repository root:

```bash
python examples/research_agent.py
python examples/multi_agent_workflow.py
```

Validate the sample configuration:

```bash
nox-agent validate-config nox.toml
```

## Working examples

| Example | What it demonstrates |
| --- | --- |
| `examples/research_agent.py` | Reads local notes and publishes findings |
| `examples/data_processing_agent.py` | Aggregates a synthetic JSON fixture |
| `examples/monitoring_agent.py` | Emits health snapshots while another agent runs |
| `examples/reporting_agent.py` | Writes a local report from processing events |
| `examples/multi_agent_workflow.py` | Research, processing, reporting, and monitoring together |
| `examples/failing_agent_recovery.py` | Transient recovery and isolation of a permanently failing agent |
| `examples/mixed_failure_isolation.py` | Healthy agents continue while another agent repeatedly fails |

All examples use local files only. Generated files are written to `examples/output/`.

## Configuration

Configuration can be supplied in code, in TOML, or through `NOX_*` environment variables.

```toml
[runtime]
log_level = "INFO"
max_restarts = 3
heartbeat_interval_seconds = 1.0
heartbeat_timeout_seconds = 8.0
overlap_policy = "skip"
lock_path = ".nox/runtime.lock"
```

Important fields:

- `heartbeat_timeout_seconds` must be greater than `heartbeat_interval_seconds`
- `max_restarts` is the recovery budget after failed cycles
- `overlap_policy` is `skip` or `wait`
- `lock_path` enables single-instance protection when set
- `cycle_timeout_seconds` optionally bounds a single `run_once` call
- `task_timeout_seconds` optionally bounds `submit()` work
- `event_handler_timeout_seconds` optionally bounds event handlers
- `stall_timeout_seconds` marks a cycle as stalled when it runs too long
- `event_queue_size` bounds concurrent event publication
- `completed_task_limit` bounds remembered completed task IDs

See `nox.toml`, `.env.example`, [docs/configuration.md](docs/configuration.md), [docs/troubleshooting.md](docs/troubleshooting.md), [docs/migration.md](docs/migration.md), and [docs/benchmarks.md](docs/benchmarks.md).

## Migrating from 0.1.0

- `submit()` now raises `TaskRejectedError` unless the target agent is running or paused.
- Optional timeouts remain unset by default, matching 0.1.0 wait-until-finished behavior.
- Completed task IDs are remembered up to `completed_task_limit` instead of growing without bound.
- Disabling `isolate_failures` now stops the runtime after a terminal agent failure.
- Recursive event publication is bounded. See [docs/migration.md](docs/migration.md) for examples.

## Agent lifecycle

1. Register agents before `start()`.
2. `start()` acquires the optional instance lock and launches one task per agent.
3. Each agent runs `setup()`, then cycles `run_once()` on its interval.
4. `pause(name)` stops new cycles for that agent; `resume(name)` continues them.
5. `stop()` requests shutdown, waits up to `shutdown_timeout_seconds`, then cancels remaining tasks and runs `teardown()`.

Agents may declare `depends_on`. A dependent agent waits until its dependencies are running or paused. If a dependency fails, the dependent agent is isolated.

## Failure recovery

When `run_once` raises:

1. The failure is logged and counted.
2. An incident is sent to the configured notifier.
3. If recovery is enabled and the restart budget remains, the agent enters `recovering`, waits with exponential backoff, and returns to `running`.
4. If recovery is disabled or the budget is exhausted, the agent enters `failed` and its loop exits.
5. Sibling agents keep running when `isolate_failures` is true. If isolation is disabled, a terminal agent failure stops the runtime.

Retries for application code are also available through `retry_async` and `retry_sync`.

## Observability

- Structured logs go to stderr. JSON is the default.
- `orchestrator.health()` returns per-agent state, heartbeat age, stall status, metrics, and an overall status of `healthy`, `degraded`, `unhealthy`, or `unknown`.
- `orchestrator.metrics.snapshot()` returns process counters and duration statistics.
- Notification failures are logged and counted. They do not stop the runtime.

Telegram delivery is optional. Set `NOX_TELEGRAM_BOT_TOKEN` and `NOX_TELEGRAM_CHAT_ID` only if you construct `TelegramNotifier`. The examples do not use Telegram.

## Testing

```bash
python -m pip install -e ".[dev]"
pytest --cov=nox_agent --cov-report=term-missing
ruff check src tests examples
mypy src/nox_agent
```

The test suite covers registration, lifecycle transitions, task execution, event routing, failure isolation, heartbeats, retries, recovery, shutdown, configuration validation, duplicate execution protection, notification failures, stall detection, timeouts, queue backpressure, and a multi-agent workflow.

## Benchmarks

A standard-library benchmark suite is available for local measurement:

```bash
python benchmarks/compare.py --src src --agents 1,10,50,100 --duration 5 --warmup 2 --runs 10
```

Compare versions on the same machine and with the same arguments. Results depend on hardware and interpreter load.

## Contribution guidelines

See [CONTRIBUTING.md](CONTRIBUTING.md), [SECURITY.md](SECURITY.md), and [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md).

## Known limitations

- The runtime is in-process and asyncio-based. It does not supervise OS subprocesses.
- The instance lock is local to one machine. It is not a distributed lock.
- Heartbeats show that an agent task is alive. A blocked native call can still delay pulses.
- Stall detection reports a long-running cycle. It does not cancel that cycle unless `cycle_timeout_seconds` is also set.
- Completed task IDs are remembered in memory up to `completed_task_limit`.
- There is no persistent task queue, cluster membership, or cross-host coordination.
- Telegram support is a thin optional adapter, not a full bot framework.
- LLM providers are intentionally out of scope for the core runtime.

## Development roadmap

v0.3.0 is planned and not implemented. Recommended priorities:

- Optional persistent local task journal so duplicate protection can survive process restarts
- Optional metrics export for local snapshots
- Optional subprocess agent adapter for isolation from blocked native calls
- Additional notification adapters that keep credentials in the environment
- CI action runtime updates for current GitHub-hosted runners

See [docs/future-issues.md](docs/future-issues.md) for draft issue text.

## License

MIT. See [LICENSE](LICENSE).

This repository is a clean-room framework inspired by operational reliability patterns such as supervision, heartbeats, and bounded recovery. It does not include proprietary application logic from any private system.
