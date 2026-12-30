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
