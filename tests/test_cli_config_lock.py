import json
import subprocess
import sys
from pathlib import Path

import pytest

from nox_agent.cli import create_orchestrator, main
from nox_agent.config import RetryPolicy, RuntimeConfig, load_config
from nox_agent.errors import ConfigurationError, RetryExhaustedError
from nox_agent.logging import configure_logging, get_logger
from nox_agent.metrics import MetricsRegistry
from nox_agent.notifications import Incident, TelegramNotifier
from nox_agent.retry import retry_sync
from nox_agent.sqlite import connect, sqlite_status, with_contention_retry


def test_cli_missing_config_file(capsys) -> None:
    assert main(["validate-config", "missing-nox.toml"]) == 2
    captured = capsys.readouterr()
    assert "not found" in captured.err


def test_cli_oserror(monkeypatch: pytest.MonkeyPatch, capsys) -> None:
    def boom(path):
        raise OSError("permission denied")

    monkeypatch.setattr("nox_agent.cli.load_config", boom)
    assert main(["validate-config", "nox.toml"]) == 2
    captured = capsys.readouterr()
    assert "unable to read configuration" in captured.err


def test_module_entrypoint_version() -> None:
    result = subprocess.run(
        [sys.executable, "-m", "nox_agent", "version"],
        check=False,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0
    assert result.stdout.strip() == "0.2.0"


def test_create_orchestrator_from_defaults() -> None:
    orchestrator = create_orchestrator()
    assert orchestrator.config.max_restarts >= 0


def test_load_config_new_runtime_fields(tmp_path: Path) -> None:
    path = tmp_path / "nox.toml"
    path.write_text(
        """
[runtime]
task_timeout_seconds = 1.5
event_handler_timeout_seconds = 0.5
stall_timeout_seconds = 2.0
completed_task_limit = 8
event_queue_size = 4
""",
        encoding="utf-8",
    )
    config = load_config(
        path,
        environ={
            "NOX_TASK_TIMEOUT_SECONDS": "2.5",
            "NOX_COMPLETED_TASK_LIMIT": "16",
        },
    )
    assert config.task_timeout_seconds == 2.5
    assert config.event_handler_timeout_seconds == 0.5
    assert config.stall_timeout_seconds == 2.0
    assert config.completed_task_limit == 16
    assert config.event_queue_size == 4


def test_rejects_invalid_new_timeouts() -> None:
    with pytest.raises(ConfigurationError):
        RuntimeConfig(task_timeout_seconds=0)
    with pytest.raises(ConfigurationError):
        RuntimeConfig(event_handler_timeout_seconds=-1)
    with pytest.raises(ConfigurationError):
        RuntimeConfig(stall_timeout_seconds=0)
    with pytest.raises(ConfigurationError):
        RuntimeConfig(completed_task_limit=0)
    with pytest.raises(ConfigurationError):
        RuntimeConfig(heartbeat_interval_seconds=float("nan"))
    with pytest.raises(ConfigurationError):
        RuntimeConfig(max_restarts=True)  # type: ignore[arg-type]
    with pytest.raises(ConfigurationError):
        load_config(environ={"NOX_LOG_JSON": "maybe"})


def test_plain_logging_and_metrics_snapshot() -> None:
    logger = configure_logging(level="DEBUG", json_output=False)
    bound = logger.bind(agent="alpha")
    bound.info("hello", token="secret")
    get_logger("events").debug("ready")
    registry = MetricsRegistry()
    registry.increment("custom")
    snapshot = registry.snapshot()
    assert snapshot["counters"]["custom"] == 1
    assert registry.agent("alpha").snapshot()["duration"]["average_seconds"] is None


def test_sqlite_helpers(tmp_path: Path) -> None:
    db_path = tmp_path / "nested" / "app.db"
    connection = connect(db_path)
    try:
        connection.execute("CREATE TABLE items(id INTEGER PRIMARY KEY)")
        connection.commit()
    finally:
        connection.close()
    readonly = connect(db_path, readonly=True)
    try:
        assert readonly.execute("SELECT COUNT(*) AS n FROM items").fetchone()["n"] == 0
    finally:
        readonly.close()
    error = Exception("other")
    assert sqlite_status(error) == "SQLITE_ERROR"

    def fail() -> None:
        raise RuntimeError("not sqlite")

    with pytest.raises(RuntimeError):
        with_contention_retry(fail)


def test_retry_sync_exhausts() -> None:
    def always() -> None:
        raise ValueError("nope")

    with pytest.raises(RetryExhaustedError):
        retry_sync(always, RetryPolicy(max_attempts=1, base_delay_seconds=0, max_delay_seconds=0, jitter_ratio=0))


def test_telegram_send_uses_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    captured: dict[str, object] = {}

    class FakeResponse:
        def read(self) -> bytes:
            return json.dumps({"ok": True}).encode("utf-8")

        def __enter__(self) -> "FakeResponse":
            return self

        def __exit__(self, *args: object) -> None:
            return None

    def fake_urlopen(req, timeout=0):
        captured["url"] = req.full_url
        captured["timeout"] = timeout
        return FakeResponse()

    monkeypatch.setattr("nox_agent.notifications.request.urlopen", fake_urlopen)
    notifier = TelegramNotifier(token="test-token", chat_id="123", timeout_seconds=1.5)
    import asyncio

    asyncio.run(notifier.send(Incident(title="hello", severity="info")))
    assert "test-token" in str(captured["url"])
    assert captured["timeout"] == 1.5
