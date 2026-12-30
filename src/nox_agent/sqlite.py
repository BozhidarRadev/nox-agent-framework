"""SQLite helpers for busy/locked contention without domain-specific schemas."""

from __future__ import annotations

import sqlite3
from collections.abc import Callable
from pathlib import Path
from typing import TypeVar

from nox_agent.config import RetryPolicy

T = TypeVar("T")

CONTENTION_CODES = {sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED, sqlite3.SQLITE_INTERRUPT}


def sqlite_status(error: BaseException) -> str:
    """Classify a SQLite error using the primary result code."""
    code = (getattr(error, "sqlite_errorcode", 0) or 0) & 0xFF
    mapping = {
        sqlite3.SQLITE_BUSY: "SQLITE_BUSY",
        sqlite3.SQLITE_LOCKED: "SQLITE_LOCKED",
        sqlite3.SQLITE_INTERRUPT: "SQLITE_INTERRUPT",
        sqlite3.SQLITE_FULL: "SQLITE_FULL",
        sqlite3.SQLITE_IOERR: "SQLITE_IOERR",
        sqlite3.SQLITE_READONLY: "SQLITE_READONLY",
        sqlite3.SQLITE_CORRUPT: "SQLITE_CORRUPT",
        sqlite3.SQLITE_CANTOPEN: "SQLITE_CANTOPEN",
        sqlite3.SQLITE_CONSTRAINT: "SQLITE_CONSTRAINT",
    }
    if code in mapping:
        return mapping[code]
    message = str(error).lower()
    if "database is locked" in message or "database is busy" in message:
        return "SQLITE_BUSY"
    return "SQLITE_ERROR"


def is_contention(error: BaseException) -> bool:
    if not isinstance(error, sqlite3.OperationalError):
        return False
    return sqlite_status(error) in {"SQLITE_BUSY", "SQLITE_LOCKED", "SQLITE_INTERRUPT"}


def connect(path: str | Path, *, busy_timeout_ms: int = 1000, readonly: bool = False) -> sqlite3.Connection:
    target = Path(path)
    if readonly:
        connection = sqlite3.connect(target.resolve().as_uri() + "?mode=ro", uri=True, timeout=busy_timeout_ms / 1000)
    else:
        target.parent.mkdir(parents=True, exist_ok=True)
        connection = sqlite3.connect(target, timeout=busy_timeout_ms / 1000)
    connection.execute(f"PRAGMA busy_timeout={int(busy_timeout_ms)}")
    connection.row_factory = sqlite3.Row
    return connection


def with_contention_retry(
    operation: Callable[[], T],
    *,
    policy: RetryPolicy | None = None,
    busy_timeout_ms: int = 1000,
) -> T:
    """Retry a SQLite operation when the failure is BUSY, LOCKED, or INTERRUPT."""
    import time

    retry_policy = policy or RetryPolicy(max_attempts=4, base_delay_seconds=0.05, max_delay_seconds=0.4)
    last_error: sqlite3.OperationalError | None = None
    for attempt in range(1, retry_policy.max_attempts + 1):
        try:
            return operation()
        except sqlite3.OperationalError as error:
            last_error = error
            if not is_contention(error) or attempt >= retry_policy.max_attempts:
                raise
            time.sleep(retry_policy.delay_for_attempt(attempt))
    assert last_error is not None
    raise last_error
