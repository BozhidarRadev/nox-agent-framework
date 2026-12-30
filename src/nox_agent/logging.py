"""Structured logging helpers that avoid leaking secrets."""

from __future__ import annotations

import json
import logging
import sys
from collections.abc import Mapping
from datetime import UTC, datetime
from typing import Any

_SENSITIVE_KEYS = {
    "password",
    "secret",
    "token",
    "api_key",
    "apikey",
    "authorization",
    "private_key",
    "credential",
    "chat_id",
    "bot_token",
}


def _redact(value: Any) -> Any:
    if isinstance(value, Mapping):
        redacted = {}
        for key, item in value.items():
            if str(key).lower() in _SENSITIVE_KEYS or any(
                marker in str(key).lower() for marker in ("token", "secret", "password", "key")
            ):
                redacted[key] = "[redacted]"
            else:
                redacted[key] = _redact(item)
        return redacted
    if isinstance(value, (list, tuple)):
        return [_redact(item) for item in value]
    return value


class JsonFormatter(logging.Formatter):
    """Emit one JSON object per log record."""

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "time": datetime.now(UTC).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        extra = getattr(record, "nox_fields", None)
        if isinstance(extra, Mapping):
            payload.update(_redact(dict(extra)))
        if record.exc_info:
            payload["exception_type"] = record.exc_info[0].__name__ if record.exc_info[0] else "Exception"
        return json.dumps(payload, default=str, separators=(",", ":"))


class StructuredLogger:
    """Small adapter that attaches structured fields to stdlib log records."""

    def __init__(self, logger: logging.Logger) -> None:
        self._logger = logger

    def bind(self, **fields: Any) -> BoundLogger:
        return BoundLogger(self._logger, fields)

    def log(self, level: int, message: str, **fields: Any) -> None:
        self._logger.log(level, message, extra={"nox_fields": fields})

    def debug(self, message: str, **fields: Any) -> None:
        self.log(logging.DEBUG, message, **fields)

    def info(self, message: str, **fields: Any) -> None:
        self.log(logging.INFO, message, **fields)

    def warning(self, message: str, **fields: Any) -> None:
        self.log(logging.WARNING, message, **fields)

    def error(self, message: str, **fields: Any) -> None:
        self.log(logging.ERROR, message, **fields)


class BoundLogger(StructuredLogger):
    def __init__(self, logger: logging.Logger, fields: Mapping[str, Any]) -> None:
        super().__init__(logger)
        self._fields = dict(fields)

    def log(self, level: int, message: str, **fields: Any) -> None:
        merged = {**self._fields, **fields}
        self._logger.log(level, message, extra={"nox_fields": merged})


def configure_logging(*, level: str = "INFO", json_output: bool = True, stream: Any = None) -> StructuredLogger:
    """Configure the ``nox_agent`` logger and return a structured adapter."""
    logger = logging.getLogger("nox_agent")
    logger.handlers.clear()
    logger.setLevel(getattr(logging, level.upper(), logging.INFO))
    logger.propagate = False
    handler = logging.StreamHandler(stream or sys.stderr)
    if json_output:
        handler.setFormatter(JsonFormatter())
    else:
        handler.setFormatter(logging.Formatter("%(asctime)s | %(levelname)s | %(name)s | %(message)s"))
    logger.addHandler(handler)
    return StructuredLogger(logger)


def get_logger(name: str | None = None) -> StructuredLogger:
    logger = logging.getLogger("nox_agent" if not name else f"nox_agent.{name}")
    if not logging.getLogger("nox_agent").handlers:
        configure_logging()
    return StructuredLogger(logger)
