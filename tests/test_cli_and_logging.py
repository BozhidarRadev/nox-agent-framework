import logging
from pathlib import Path

from nox_agent.cli import main
from nox_agent.logging import JsonFormatter, configure_logging


def test_cli_version(capsys) -> None:
    assert main(["version"]) == 0
    captured = capsys.readouterr()
    assert captured.out.strip() == "0.2.0"


def test_cli_validate_config(tmp_path: Path, capsys) -> None:
    path = tmp_path / "ok.toml"
    path.write_text('[runtime]\nlog_level = "INFO"\n', encoding="utf-8")
    assert main(["validate-config", str(path)]) == 0
    captured = capsys.readouterr()
    assert '"ok": true' in captured.out


def test_json_formatter_redacts_secrets() -> None:
    configure_logging(level="INFO", json_output=True)
    record = logging.LogRecord("nox_agent", logging.INFO, __file__, 1, "hello", (), None)
    record.nox_fields = {"token": "abc", "agent": "research"}  # type: ignore[attr-defined]
    rendered = JsonFormatter().format(record)
    assert "abc" not in rendered
    assert "[redacted]" in rendered
    assert "research" in rendered
