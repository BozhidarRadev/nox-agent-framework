import sqlite3
import threading
import time
from pathlib import Path

import pytest
from tests.helpers import RecordingAgent

from nox_agent.config import RetryPolicy, RuntimeConfig
from nox_agent.errors import DuplicateExecutionError, InstanceLockError
from nox_agent.heartbeat import HeartbeatMonitor
from nox_agent.lock import InstanceLock
from nox_agent.notifications import CompositeNotifier, Incident, MemoryNotifier
from nox_agent.orchestrator import Orchestrator
from nox_agent.scheduler import InFlightGuard
from nox_agent.sqlite import connect, is_contention, sqlite_status, with_contention_retry


def test_heartbeat_detects_stale_agents() -> None:
    monitor = HeartbeatMonitor(timeout_seconds=0.2)
    monitor.beat("worker", now=10.0)
    assert monitor.is_stale("worker", now=10.1) is False
    assert monitor.is_stale("worker", now=10.3) is True
    assert monitor.stale_agents(now=10.3) == ["worker"]


def test_inflight_guard_blocks_duplicates() -> None:
    guard = InFlightGuard()
    assert guard.acquire("job") is True
    assert guard.acquire("job") is False
    with pytest.raises(DuplicateExecutionError):
        guard.require("job")
    guard.release("job")
    guard.require("job")


def test_single_instance_lock(tmp_path: Path) -> None:
    path = tmp_path / "runtime.lock"
    first = InstanceLock(path)
    second = InstanceLock(path)
    first.acquire()
    with pytest.raises(InstanceLockError):
        second.acquire()
    first.release()
    second.acquire()
    second.release()


def test_sqlite_contention_retry(tmp_path: Path) -> None:
    db_path = tmp_path / "app.db"
    writer = connect(db_path, busy_timeout_ms=50)
    writer.execute("CREATE TABLE items(id INTEGER PRIMARY KEY, value TEXT)")
    writer.commit()
    holder = sqlite3.connect(db_path, timeout=0.05, check_same_thread=False)
    holder.execute("BEGIN IMMEDIATE")
    holder.execute("INSERT INTO items(value) VALUES ('held')")

    attempts = {"count": 0}

    def write() -> None:
        attempts["count"] += 1
        connection = connect(db_path, busy_timeout_ms=20)
        try:
            connection.execute("INSERT INTO items(value) VALUES ('retry')")
            connection.commit()
        finally:
            connection.close()

    def releaser() -> None:
        time.sleep(0.12)
        holder.commit()
        holder.close()

    thread = threading.Thread(target=releaser)
    thread.start()
    try:
        with_contention_retry(
            write,
            policy=RetryPolicy(max_attempts=8, base_delay_seconds=0.03, max_delay_seconds=0.05, jitter_ratio=0),
        )
        thread.join()
        reader = connect(db_path, readonly=True)
        try:
            values = [row["value"] for row in reader.execute("SELECT value FROM items ORDER BY id")]
        finally:
            reader.close()
    finally:
        writer.close()
    assert "retry" in values
    assert attempts["count"] >= 1


def test_sqlite_status_classifies_busy() -> None:
    error = sqlite3.OperationalError("database is locked")
    error.sqlite_errorcode = sqlite3.SQLITE_BUSY  # type: ignore[attr-defined]
    assert sqlite_status(error) == "SQLITE_BUSY"
    assert is_contention(error) is True


@pytest.mark.asyncio
async def test_notification_failures_do_not_stop_runtime() -> None:
    class Boom:
        async def send(self, incident: Incident) -> None:
            raise RuntimeError("delivery failed")

    memory = MemoryNotifier()
    notifier = CompositeNotifier([Boom(), memory])
    agent = RecordingAgent("alpha", interval_seconds=0.05, fail_times=1)
    orchestrator = Orchestrator(
        RuntimeConfig(
            log_json=False,
            heartbeat_timeout_seconds=2,
            restart_retry=RetryPolicy(max_attempts=2, base_delay_seconds=0.01, max_delay_seconds=0.02, jitter_ratio=0),
        ),
        notifier=notifier,
    )
    orchestrator.register(agent)
    await orchestrator.start()
    from tests.test_lifecycle import _wait_until

    await _wait_until(lambda: len(memory.incidents) >= 1, seconds=2)
    assert notifier.failures >= 1
    await orchestrator.stop()


@pytest.mark.asyncio
async def test_runtime_lock_prevents_second_orchestrator(tmp_path: Path) -> None:
    lock_path = tmp_path / "orch.lock"
    first = Orchestrator(RuntimeConfig(log_json=False, lock_path=lock_path, heartbeat_timeout_seconds=2))
    second = Orchestrator(RuntimeConfig(log_json=False, lock_path=lock_path, heartbeat_timeout_seconds=2))
    first.register(RecordingAgent("one"))
    second.register(RecordingAgent("two"))
    await first.start()
    with pytest.raises(InstanceLockError):
        await second.start()
    await first.stop()
