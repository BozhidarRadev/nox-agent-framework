from pathlib import Path

import pytest
from tests.helpers import RecordingAgent

from nox_agent.cli import main
from nox_agent.config import RuntimeConfig, config_from_mapping, load_config
from nox_agent.errors import AgentRegistrationError, ConfigurationError, DependencyError
from nox_agent.notifications import TelegramNotifier
from nox_agent.orchestrator import Orchestrator


def test_config_mapping_errors() -> None:
    with pytest.raises(ConfigurationError):
        config_from_mapping({"retry": "nope"})
    with pytest.raises(ConfigurationError):
        config_from_mapping({"unknown_field": 1})
    with pytest.raises(ConfigurationError):
        RuntimeConfig(log_level="VERBOSE")
    with pytest.raises(ConfigurationError):
        RuntimeConfig().with_overrides(not_a_field=True)
    with pytest.raises(ConfigurationError):
        load_config(environ={"NOX_MAX_RESTARTS": "abc"})


def test_invalid_toml(tmp_path: Path) -> None:
    path = tmp_path / "bad.toml"
    path.write_text("[[[", encoding="utf-8")
    with pytest.raises(ConfigurationError, match="Invalid TOML"):
        load_config(path, environ={})


def test_cli_invalid_config(tmp_path: Path, capsys) -> None:
    path = tmp_path / "bad.toml"
    path.write_text('[runtime]\nlog_level = "NOPE"\n', encoding="utf-8")
    assert main(["validate-config", str(path)]) == 2
    captured = capsys.readouterr()
    assert "error:" in captured.err


def test_telegram_requires_credentials(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("NOX_TELEGRAM_BOT_TOKEN", raising=False)
    monkeypatch.delenv("NOX_TELEGRAM_CHAT_ID", raising=False)
    with pytest.raises(ValueError, match="Telegram"):
        TelegramNotifier()


@pytest.mark.asyncio
async def test_unknown_agent_and_missing_dependency() -> None:
    orchestrator = Orchestrator(RuntimeConfig(log_json=False))
    with pytest.raises(AgentRegistrationError):
        orchestrator.get_state("missing")
    orchestrator.register(RecordingAgent("child", depends_on=("parent",)))
    with pytest.raises(DependencyError):
        await orchestrator.start()
