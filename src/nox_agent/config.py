"""Validated runtime configuration with conservative defaults."""

from __future__ import annotations

import os
import tomllib
from collections.abc import Mapping
from dataclasses import dataclass, field, fields, replace
from pathlib import Path
from typing import Any

from nox_agent.errors import ConfigurationError

_LOG_LEVELS = {"CRITICAL", "ERROR", "WARNING", "INFO", "DEBUG"}
_OVERLAP_POLICIES = {"skip", "wait"}


def _require_positive(name: str, value: float, *, allow_zero: bool = False) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ConfigurationError(f"{name} must be a number, got {type(value).__name__}")
    number = float(value)
    if number != number or number in (float("inf"), float("-inf")):
        raise ConfigurationError(f"{name} must be a finite number")
    if allow_zero:
        if number < 0:
            raise ConfigurationError(f"{name} must be >= 0, got {number}")
    elif number <= 0:
        raise ConfigurationError(f"{name} must be > 0, got {number}")
    return number


def _require_int(name: str, value: int, *, minimum: int = 0) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ConfigurationError(f"{name} must be an integer, got {type(value).__name__}")
    if value < minimum:
        raise ConfigurationError(f"{name} must be >= {minimum}, got {value}")
    return value


@dataclass(frozen=True, slots=True)
class RetryPolicy:
    """Bounded retry policy with exponential backoff and optional jitter."""

    max_attempts: int = 3
    base_delay_seconds: float = 0.25
    max_delay_seconds: float = 8.0
    multiplier: float = 2.0
    jitter_ratio: float = 0.1

    def __post_init__(self) -> None:
        _require_int("max_attempts", self.max_attempts, minimum=1)
        _require_positive("base_delay_seconds", self.base_delay_seconds, allow_zero=True)
        _require_positive("max_delay_seconds", self.max_delay_seconds, allow_zero=True)
        _require_positive("multiplier", self.multiplier)
        if self.max_delay_seconds < self.base_delay_seconds:
            raise ConfigurationError("max_delay_seconds must be >= base_delay_seconds")
        if not 0 <= float(self.jitter_ratio) <= 1:
            raise ConfigurationError("jitter_ratio must be between 0 and 1")

    def delay_for_attempt(self, attempt: int, *, rng: Any | None = None) -> float:
        """Return the delay before the given 1-based retry attempt."""
        if attempt < 1:
            raise ConfigurationError("attempt must be >= 1")
        delay = min(self.max_delay_seconds, self.base_delay_seconds * (self.multiplier ** (attempt - 1)))
        if self.jitter_ratio and delay:
            import random

            generator = rng or random
            spread = delay * float(self.jitter_ratio)
            delay = max(0.0, delay + generator.uniform(-spread, spread))
            delay = min(self.max_delay_seconds, delay)
        return delay


@dataclass(frozen=True, slots=True)
class RuntimeConfig:
    """Process-wide settings for the agent runtime and orchestrator."""

    heartbeat_interval_seconds: float = 1.0
    heartbeat_timeout_seconds: float = 8.0
    health_check_interval_seconds: float = 1.0
    shutdown_timeout_seconds: float = 10.0
    default_agent_interval_seconds: float = 1.0
    cycle_timeout_seconds: float | None = None
    task_timeout_seconds: float | None = None
    event_handler_timeout_seconds: float | None = None
    stall_timeout_seconds: float | None = None
    max_restarts: int = 3
    overlap_policy: str = "skip"
    isolate_failures: bool = True
    recover_failed_agents: bool = True
    lock_path: Path | None = None
    log_level: str = "INFO"
    log_json: bool = True
    metrics_enabled: bool = True
    event_queue_size: int = 256
    completed_task_limit: int = 1024
    sqlite_busy_timeout_ms: int = 1000
    retry: RetryPolicy = field(default_factory=RetryPolicy)
    restart_retry: RetryPolicy = field(
        default_factory=lambda: RetryPolicy(
            max_attempts=3,
            base_delay_seconds=0.5,
            max_delay_seconds=8.0,
            multiplier=2.0,
            jitter_ratio=0.05,
        )
    )

    def __post_init__(self) -> None:
        _require_positive("heartbeat_interval_seconds", self.heartbeat_interval_seconds)
        _require_positive("heartbeat_timeout_seconds", self.heartbeat_timeout_seconds)
        _require_positive("health_check_interval_seconds", self.health_check_interval_seconds)
        _require_positive("shutdown_timeout_seconds", self.shutdown_timeout_seconds)
        _require_positive("default_agent_interval_seconds", self.default_agent_interval_seconds)
        if self.heartbeat_timeout_seconds <= self.heartbeat_interval_seconds:
            raise ConfigurationError("heartbeat_timeout_seconds must be greater than heartbeat_interval_seconds")
        if self.cycle_timeout_seconds is not None:
            _require_positive("cycle_timeout_seconds", self.cycle_timeout_seconds)
        if self.task_timeout_seconds is not None:
            _require_positive("task_timeout_seconds", self.task_timeout_seconds)
        if self.event_handler_timeout_seconds is not None:
            _require_positive("event_handler_timeout_seconds", self.event_handler_timeout_seconds)
        if self.stall_timeout_seconds is not None:
            _require_positive("stall_timeout_seconds", self.stall_timeout_seconds)
        _require_int("max_restarts", self.max_restarts, minimum=0)
        if self.overlap_policy not in _OVERLAP_POLICIES:
            raise ConfigurationError(
                f"overlap_policy must be one of {sorted(_OVERLAP_POLICIES)}, got {self.overlap_policy!r}"
            )
        if not isinstance(self.isolate_failures, bool) or not isinstance(self.recover_failed_agents, bool):
            raise ConfigurationError("isolate_failures and recover_failed_agents must be booleans")
        level = str(self.log_level).upper()
        if level not in _LOG_LEVELS:
            raise ConfigurationError(f"log_level must be one of {sorted(_LOG_LEVELS)}")
        object.__setattr__(self, "log_level", level)
        if self.lock_path is not None:
            object.__setattr__(self, "lock_path", Path(self.lock_path))
        _require_int("event_queue_size", self.event_queue_size, minimum=1)
        _require_int("completed_task_limit", self.completed_task_limit, minimum=1)
        _require_int("sqlite_busy_timeout_ms", self.sqlite_busy_timeout_ms, minimum=0)
        if not isinstance(self.retry, RetryPolicy) or not isinstance(self.restart_retry, RetryPolicy):
            raise ConfigurationError("retry and restart_retry must be RetryPolicy instances")

    def with_overrides(self, **changes: Any) -> RuntimeConfig:
        known = {item.name for item in fields(self)}
        unknown = set(changes) - known
        if unknown:
            raise ConfigurationError(f"Unknown configuration fields: {sorted(unknown)}")
        return replace(self, **changes)


def _coerce_path(value: Any) -> Path | None:
    if value in (None, "", False):
        return None
    return Path(str(value))


def _coerce_bool(name: str, value: Any) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        lowered = value.strip().lower()
        if lowered in {"1", "true", "yes", "on"}:
            return True
        if lowered in {"0", "false", "no", "off"}:
            return False
    raise ConfigurationError(f"{name} must be a boolean")


def config_from_mapping(data: Mapping[str, Any] | None = None) -> RuntimeConfig:
    """Build a RuntimeConfig from a nested mapping, typically loaded from TOML."""
    payload = dict(data or {})
    retry_data = payload.pop("retry", None)
    restart_data = payload.pop("restart_retry", None)
    if "lock_path" in payload:
        payload["lock_path"] = _coerce_path(payload["lock_path"])
    for flag in ("log_json", "metrics_enabled", "isolate_failures", "recover_failed_agents"):
        if flag in payload:
            payload[flag] = _coerce_bool(flag, payload[flag])
    if retry_data is not None:
        if not isinstance(retry_data, Mapping):
            raise ConfigurationError("retry must be a table/object")
        payload["retry"] = RetryPolicy(**dict(retry_data))
    if restart_data is not None:
        if not isinstance(restart_data, Mapping):
            raise ConfigurationError("restart_retry must be a table/object")
        payload["restart_retry"] = RetryPolicy(**dict(restart_data))
    try:
        return RuntimeConfig(**payload)
    except TypeError as error:
        raise ConfigurationError(f"Invalid configuration: {error}") from error


def load_config(
    path: str | Path | None = None,
    *,
    environ: Mapping[str, str] | None = None,
) -> RuntimeConfig:
    """Load configuration from an optional TOML file and environment overrides.

    Environment variables use the ``NOX_`` prefix, for example ``NOX_LOG_LEVEL``.
    Secrets are never read by this function.
    """
    env = dict(os.environ if environ is None else environ)
    data: dict[str, Any] = {}
    if path is not None:
        config_path = Path(path)
        if not config_path.is_file():
            raise ConfigurationError(f"Configuration file not found: {config_path}")
        try:
            loaded = tomllib.loads(config_path.read_text(encoding="utf-8"))
        except tomllib.TOMLDecodeError as error:
            raise ConfigurationError(f"Invalid TOML in {config_path}: {error}") from error
        if not isinstance(loaded, dict):
            raise ConfigurationError("Configuration root must be a table")
        runtime_table = loaded.get("runtime", loaded)
        if not isinstance(runtime_table, dict):
            raise ConfigurationError("[runtime] must be a table")
        data.update(runtime_table)

    env_map = {
        "NOX_HEARTBEAT_INTERVAL_SECONDS": ("heartbeat_interval_seconds", float),
        "NOX_HEARTBEAT_TIMEOUT_SECONDS": ("heartbeat_timeout_seconds", float),
        "NOX_HEALTH_CHECK_INTERVAL_SECONDS": ("health_check_interval_seconds", float),
        "NOX_SHUTDOWN_TIMEOUT_SECONDS": ("shutdown_timeout_seconds", float),
        "NOX_DEFAULT_AGENT_INTERVAL_SECONDS": ("default_agent_interval_seconds", float),
        "NOX_CYCLE_TIMEOUT_SECONDS": ("cycle_timeout_seconds", float),
        "NOX_TASK_TIMEOUT_SECONDS": ("task_timeout_seconds", float),
        "NOX_EVENT_HANDLER_TIMEOUT_SECONDS": ("event_handler_timeout_seconds", float),
        "NOX_STALL_TIMEOUT_SECONDS": ("stall_timeout_seconds", float),
        "NOX_MAX_RESTARTS": ("max_restarts", int),
        "NOX_OVERLAP_POLICY": ("overlap_policy", str),
        "NOX_LOCK_PATH": ("lock_path", str),
        "NOX_LOG_LEVEL": ("log_level", str),
        "NOX_LOG_JSON": ("log_json", str),
        "NOX_EVENT_QUEUE_SIZE": ("event_queue_size", int),
        "NOX_COMPLETED_TASK_LIMIT": ("completed_task_limit", int),
        "NOX_SQLITE_BUSY_TIMEOUT_MS": ("sqlite_busy_timeout_ms", int),
        "NOX_ISOLATE_FAILURES": ("isolate_failures", str),
        "NOX_RECOVER_FAILED_AGENTS": ("recover_failed_agents", str),
    }
    for env_name, (field_name, caster) in env_map.items():
        if env_name in env and env[env_name] != "":
            raw = env[env_name]
            try:
                data[field_name] = caster(raw) if caster is not str else raw
            except (TypeError, ValueError) as error:
                raise ConfigurationError(f"{env_name} has an invalid value") from error
    return config_from_mapping(data)
