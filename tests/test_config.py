from pathlib import Path

import pytest

from nox_agent.config import RetryPolicy, RuntimeConfig, load_config
from nox_agent.errors import ConfigurationError


def test_default_config_is_valid() -> None:
    config = RuntimeConfig()
    assert config.max_restarts == 3
    assert config.overlap_policy == "skip"


def test_rejects_invalid_heartbeat_relationship() -> None:
    with pytest.raises(ConfigurationError, match="heartbeat_timeout_seconds"):
        RuntimeConfig(heartbeat_interval_seconds=5, heartbeat_timeout_seconds=5)


def test_rejects_unknown_overlap_policy() -> None:
    with pytest.raises(ConfigurationError, match="overlap_policy"):
        RuntimeConfig(overlap_policy="parallel")


def test_retry_policy_rejects_inverted_delays() -> None:
    with pytest.raises(ConfigurationError, match="max_delay_seconds"):
        RetryPolicy(base_delay_seconds=2, max_delay_seconds=1)


def test_load_config_from_toml_and_env(tmp_path: Path) -> None:
    path = tmp_path / "nox.toml"
    path.write_text(
        """
[runtime]
log_level = "DEBUG"
max_restarts = 1
lock_path = "runtime.lock"

[runtime.retry]
max_attempts = 2
base_delay_seconds = 0.1
max_delay_seconds = 0.2
""",
        encoding="utf-8",
    )
    config = load_config(path, environ={"NOX_LOG_LEVEL": "WARNING"})
    assert config.log_level == "WARNING"
    assert config.max_restarts == 1
    assert config.retry.max_attempts == 2
    assert config.lock_path == Path("runtime.lock")


def test_missing_config_file() -> None:
    with pytest.raises(ConfigurationError, match="not found"):
        load_config("does-not-exist.toml", environ={})
