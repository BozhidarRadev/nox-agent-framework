# Troubleshooting

## Installation

Use Python 3.11 or newer. Create a virtual environment before installing:

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -e .
```

On Windows PowerShell, activate with `.venv\Scripts\Activate.ps1`.

## Configuration errors

`nox-agent validate-config nox.toml` reports the first validation failure. Common causes:

- `heartbeat_timeout_seconds` is not greater than `heartbeat_interval_seconds`
- a timeout is zero, negative, or not a number
- `overlap_policy` is not `skip` or `wait`
- an environment override such as `NOX_MAX_RESTARTS` is not an integer

`load_config` does not read `.env` files automatically.

## An agent stays in `starting`

A dependent agent waits until every name in `depends_on` is `running` or `paused`. Confirm those agents are registered and have completed `setup()`.

## An agent is `unhealthy` but still running

Health becomes `unhealthy` when heartbeats are stale or a cycle exceeds `stall_timeout_seconds`. A long `run_once` that still yields to the event loop can keep heartbeats fresh while stall detection reports the slow cycle.

## Event publication stalls

If a handler schedules `publish()` onto another task and then waits for that task, a saturated bus can deadlock. Publish follow-up events on the same task, or do not wait for the scheduled publication while holding the handler.

Recursive publish chains stop at the event bus `max_publish_depth`.

## Tasks are rejected

`submit()` accepts work only while the target agent is `running` or `paused`. Duplicate task IDs are rejected while a task is in flight and after it completes, until the completed-task history reaches `completed_task_limit`.

## Shutdown is slow

`stop()` waits up to `shutdown_timeout_seconds` for agent tasks, then cancels remaining work and runs `teardown()`. Reduce hang time inside `run_once`, or set `cycle_timeout_seconds`.

## Lock errors

`InstanceLockError` means another process holds `lock_path`. Stop the other runtime or choose a different lock file. The lock is local to one machine.

## Notifications

Notification failures are logged and counted. They do not stop the runtime. Telegram delivery requires `NOX_TELEGRAM_BOT_TOKEN` and `NOX_TELEGRAM_CHAT_ID` and is never enabled by the examples.

## GitHub Actions

If workflow jobs remain queued with no assigned runner, the repository configuration may still be valid. Check GitHub Actions status and account runner availability before treating CI as failed or passing.
