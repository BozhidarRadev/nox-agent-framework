# Configuration

`RuntimeConfig` validates values at construction time. Invalid combinations raise `ConfigurationError`.

## Loading order

1. Defaults from `RuntimeConfig`
2. TOML file passed to `load_config(path)`
3. `NOX_*` environment overrides

`load_config` does not read `.env` files automatically. Export variables or load them yourself if needed.

## Retry tables

`retry` applies to helper retries. `restart_retry` applies to agent recovery delays.

Both tables accept:

- `max_attempts`
- `base_delay_seconds`
- `max_delay_seconds`
- `multiplier`
- `jitter_ratio`

## Reliability fields

| Field | Default | Purpose |
| --- | --- | --- |
| `shutdown_timeout_seconds` | `10.0` | Time to wait for tasks before cancellation |
| `cycle_timeout_seconds` | unset | Optional bound for one `run_once` call |
| `task_timeout_seconds` | unset | Optional bound for `submit()` |
| `event_handler_timeout_seconds` | unset | Optional bound for event handlers |
| `stall_timeout_seconds` | unset | Marks a cycle as stalled after this duration |
| `event_queue_size` | `256` | Maximum concurrent event publications |
| `completed_task_limit` | `1024` | Maximum remembered completed task IDs |
| `max_restarts` | `3` | Recovery budget after failed cycles |
| `isolate_failures` | `true` | Keep sibling agents running after a terminal failure |

Unset optional timeouts preserve the `0.1.0` behavior of waiting until the operation finishes.
