# Migrating from 0.1.0 to 0.2.0

Most applications can upgrade without code changes. Optional timeouts remain unset by default, which preserves the 0.1.0 wait-until-finished behavior.

## `submit()` requires a running or paused agent

0.1.0 accepted a task as soon as the agent was registered. 0.2.0 raises `TaskRejectedError` unless the target agent is `running` or `paused`.

```python
from nox_agent import Orchestrator, RuntimeConfig, Task
from nox_agent.agent import AgentState

orchestrator = Orchestrator(RuntimeConfig(log_json=False))
orchestrator.register(worker)
await orchestrator.start()
while orchestrator.get_state("worker") is not AgentState.RUNNING:
    await asyncio.sleep(0.01)
await orchestrator.submit(Task(task_id="job-1", agent="worker"))
```

Import the error from `nox_agent.errors` or `nox_agent` if you want to handle rejection.

## Completed task IDs are bounded

0.1.0 remembered every completed task ID for the life of the process. 0.2.0 keeps the most recent `completed_task_limit` IDs, default `1024`. After that bound is exceeded, an old ID can be submitted again.

If an application relied on permanent in-memory duplicate rejection, raise `completed_task_limit` or keep an application-level journal.

## Failure isolation disabled

If `isolate_failures` is `false`, a terminal agent failure now stops the runtime. Leave the default `true` to keep sibling agents running.

## Event publication

Concurrent `publish()` calls wait when `event_queue_size` is saturated. A handler may publish follow-up events on the same task. A handler that schedules publication onto another task must not wait for that publication while the bus is saturated, or the two tasks can wait on each other.

Recursive publish chains stop at `max_publish_depth`, default `32`.

## Documented 0.1.0 examples

These examples still run unchanged on 0.2.0:

- `examples/research_agent.py`
- `examples/data_processing_agent.py`
- `examples/monitoring_agent.py`
- `examples/reporting_agent.py`
- `examples/failing_agent_recovery.py`
- `examples/multi_agent_workflow.py`

They register agents, start the orchestrator, and do not call `submit()` before agents are running.
