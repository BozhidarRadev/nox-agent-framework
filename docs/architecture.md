# Architecture

The framework is organized around a single orchestrator process.

## Components

| Module | Responsibility |
| --- | --- |
| `agent.py` | Agent interface, task object, lifecycle states |
| `orchestrator.py` | Registration, runtime loops, pause/resume, shutdown |
| `events.py` | Topic routing and isolated handler failures |
| `scheduler.py` | Interval/one-shot scheduling and in-flight guards |
| `heartbeat.py` | Liveness pulses and stale detection |
| `health.py` | Status classification and summaries |
| `recovery.py` | Restart-budget decisions |
| `retry.py` | Bounded exponential backoff |
| `lock.py` | Local single-instance lock |
| `metrics.py` | Cycle, duration, and counter tracking |
| `logging.py` | Structured logs and secret redaction |
| `notifications.py` | Incident delivery adapters |
| `sqlite.py` | Busy/locked retry helper |
| `config.py` | Validation and TOML/environment loading |

## Execution model

The orchestrator starts one asyncio task per agent. Agent failures are contained to that task unless isolation is disabled. A separate health loop inspects heartbeats, stalled cycles, and unexpected task exits.

```mermaid
flowchart LR
    Start[start] --> Running[agent loops]
    Running --> Health[health loop]
    Running --> Events[event bus]
    Health --> Recover[bounded recovery]
    Recover --> Running
    Recover --> Failed[isolated failure]
    Failed --> Stop[stop / teardown]
    Running --> Stop
```

## Data flow

1. An agent completes `run_once`.
2. The runtime records duration and success or failure.
3. The agent may publish an event.
4. Subscribed agents receive the event through `on_event`.
5. Health snapshots combine lifecycle state, heartbeat age, and failure counts.
