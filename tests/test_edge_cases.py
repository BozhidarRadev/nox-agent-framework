import asyncio
from pathlib import Path
from urllib import error

import pytest
from tests.helpers import RecordingAgent
from tests.test_lifecycle import _wait_until

from nox_agent.agent import Agent, AgentContext, AgentState, Task
from nox_agent.config import RetryPolicy, RuntimeConfig, config_from_mapping, load_config
from nox_agent.errors import AgentRegistrationError, ConfigurationError, DependencyError
from nox_agent.events import Event, EventBus
from nox_agent.heartbeat import HeartbeatMonitor
from nox_agent.logging import get_logger
from nox_agent.metrics import AgentMetrics
from nox_agent.notifications import Incident, TelegramNotifier
from nox_agent.orchestrator import Orchestrator
from nox_agent.retry import retry_async
from nox_agent.scheduler import Scheduler
from nox_agent.sqlite import sqlite_status


def test_agent_and_task_validation() -> None:
    class Nameless(Agent):
        async def run_once(self, ctx: AgentContext) -> None:
            return None

    with pytest.raises(ConfigurationError, match="non-empty name"):
        Nameless()

    class BadInterval(Agent):
        name = "bad"
        interval_seconds = 0

        async def run_once(self, ctx: AgentContext) -> None:
            return None

    with pytest.raises(ConfigurationError, match="interval_seconds"):
        BadInterval()

    class BadDepends(Agent):
        name = "bad-deps"
        depends_on = ["other"]  # type: ignore[assignment]

        async def run_once(self, ctx: AgentContext) -> None:
            return None

    with pytest.raises(ConfigurationError, match="depends_on"):
        BadDepends()
    with pytest.raises(ConfigurationError):
        Task(task_id="", agent="worker")
    with pytest.raises(ConfigurationError):
        Task(task_id="job", agent="")
    with pytest.raises(ConfigurationError):
        Task(task_id="job", agent="worker", payload=["nope"])  # type: ignore[arg-type]


def test_register_rejects_non_agent_and_self_dependency() -> None:
    orchestrator = Orchestrator(RuntimeConfig(log_json=False))
    with pytest.raises(AgentRegistrationError, match="Only Agent"):
        orchestrator.register(object())  # type: ignore[arg-type]
    orchestrator.register(RecordingAgent("alpha"))
    assert orchestrator.registered_agents() == ("alpha",)

    class SelfDependent(Agent):
        name = "loop"
        depends_on = ("loop",)

        async def run_once(self, ctx: AgentContext) -> None:
            return None

    looping = Orchestrator(RuntimeConfig(log_json=False))
    looping.register(SelfDependent())
    with pytest.raises(DependencyError, match="cannot depend on itself"):
        asyncio.run(looping.start())


@pytest.mark.asyncio
async def test_task_dependency_and_completed_limit() -> None:
    orchestrator = Orchestrator(
        RuntimeConfig(log_json=False, heartbeat_timeout_seconds=2, completed_task_limit=1, shutdown_timeout_seconds=1)
    )
    orchestrator.register(RecordingAgent("worker"))
    await orchestrator.start()
    await _wait_until(lambda: orchestrator.get_state("worker") is AgentState.RUNNING)
    with pytest.raises(DependencyError):
        await orchestrator.submit(Task(task_id="child", agent="worker", depends_on=("missing",)))
    await orchestrator.submit(Task(task_id="first", agent="worker"))
    await orchestrator.submit(Task(task_id="second", agent="worker"))
    result = await orchestrator.submit(Task(task_id="first", agent="worker"))
    assert result["agent"] == "worker"
    await orchestrator.stop()


@pytest.mark.asyncio
async def test_teardown_failure_does_not_block_shutdown() -> None:
    class BadTeardown(Agent):
        name = "fragile"
        interval_seconds = 0.05

        async def run_once(self, ctx: AgentContext) -> str:
            return "ok"

        async def teardown(self, ctx: AgentContext) -> None:
            raise RuntimeError("teardown failed")

    orchestrator = Orchestrator(RuntimeConfig(log_json=False, heartbeat_timeout_seconds=2, shutdown_timeout_seconds=1))
    orchestrator.register(BadTeardown())
    await orchestrator.run(duration_seconds=0.15)
    assert orchestrator.get_state("fragile") is AgentState.STOPPED


@pytest.mark.asyncio
async def test_default_hooks_and_sync_event_handler() -> None:
    class Minimal(Agent):
        name = "minimal"
        interval_seconds = 0.05

        async def run_once(self, ctx: AgentContext) -> str:
            await ctx.publish("minimal.done", {"ok": True})
            return "ok"

    agent = Minimal()
    ctx = AgentContext(
        agent_name="minimal",
        cycle=1,
        events=EventBus(),
        metrics=AgentMetrics(),
        logger=get_logger("test"),
    )
    await agent.setup(ctx)
    await agent.on_event(Event(topic="minimal.done"), ctx)
    await agent.teardown(ctx)
    assert await agent.handle_task(Task(task_id="t", agent="minimal"), ctx) == "ok"

    bus = EventBus()
    seen: list[str] = []

    def handler(event: Event) -> None:
        seen.append(event.topic)

    bus.subscribe("sync", handler)
    bus.unsubscribe(handler)
    bus.subscribe("sync", handler)
    await bus.publish(Event(topic="sync"))
    assert seen == ["sync"]
    with pytest.raises(ConfigurationError):
        Event(topic="ok", payload=["bad"])  # type: ignore[arg-type]


@pytest.mark.asyncio
async def test_event_history_limits() -> None:
    bus = EventBus()
    bus._history_limit = 2
    bus._topic_limit = 2
    for index in range(3):
        await bus.publish(Event(topic="same", payload={"n": index}))
    assert len(bus.recent("same")) == 2
    await bus.publish(Event(topic="other"))
    await bus.publish(Event(topic="third"))
    assert len(bus._history) <= 2


@pytest.mark.asyncio
async def test_retry_async_on_retry_callback() -> None:
    seen: list[int] = []

    async def on_retry(attempt: int, error: BaseException, delay: float) -> None:
        seen.append(attempt)

    attempts = {"count": 0}

    async def flaky() -> str:
        attempts["count"] += 1
        if attempts["count"] < 2:
            raise RuntimeError("again")
        return "ok"

    result = await retry_async(
        flaky,
        RetryPolicy(max_attempts=2, base_delay_seconds=0, max_delay_seconds=0, jitter_ratio=0),
        on_retry=on_retry,
    )
    assert result == "ok"
    assert seen == [1]


@pytest.mark.asyncio
async def test_scheduler_fail_and_wait() -> None:
    scheduler = Scheduler()
    item_task = scheduler.schedule_once("worker", task_id="retry-me")
    item = scheduler.due()[0]
    scheduler.fail(item, retry_delay=0)
    retried = scheduler.due()[0]
    assert retried.task.task_id == item_task.task_id
    stop = asyncio.Event()
    stop.set()
    await scheduler.wait_for_due(stop, seconds=0.01)
    interval = scheduler.schedule_interval("worker", 0.1)
    due = [entry for entry in scheduler.due() if entry.task.task_id == interval.task_id][0]
    scheduler.fail(due)


def test_heartbeat_and_config_edges(tmp_path: Path) -> None:
    with pytest.raises(ConfigurationError):
        HeartbeatMonitor(0)
    monitor = HeartbeatMonitor(1)
    assert monitor.is_stale("missing") is True
    with pytest.raises(ConfigurationError):
        RuntimeConfig(isolate_failures="yes")  # type: ignore[arg-type]
    with pytest.raises(ConfigurationError):
        RuntimeConfig(retry="nope")  # type: ignore[arg-type]
    with pytest.raises(ConfigurationError):
        config_from_mapping({"restart_retry": "nope"})
    path = tmp_path / "root.toml"
    path.write_text('log_level = "INFO"\n', encoding="utf-8")
    config = load_config(path, environ={"NOX_LOG_JSON": "false", "NOX_ISOLATE_FAILURES": "true"})
    assert config.log_json is False
    assert config.isolate_failures is True
    empty = tmp_path / "list.toml"
    empty.write_text("[]\n", encoding="utf-8")
    with pytest.raises(ConfigurationError):
        load_config(empty, environ={})
    nested = tmp_path / "nested.toml"
    nested.write_text("[runtime]\nretry = 1\n", encoding="utf-8")
    with pytest.raises(ConfigurationError):
        load_config(nested, environ={})


def test_sqlite_status_from_message_and_codes() -> None:
    locked = Exception("database is locked")
    assert sqlite_status(locked) == "SQLITE_BUSY"
    other = Exception("disk exploded")
    assert sqlite_status(other) == "SQLITE_ERROR"


def test_telegram_network_and_rejected_payload(monkeypatch: pytest.MonkeyPatch) -> None:
    notifier = TelegramNotifier(token="test-token", chat_id="123")

    def boom(req, timeout=0):
        raise error.URLError("offline")

    monkeypatch.setattr("nox_agent.notifications.request.urlopen", boom)
    with pytest.raises(RuntimeError, match="request failed"):
        notifier._send_sync(Incident(title="hello", severity="info"))

    class FakeResponse:
        def read(self) -> bytes:
            return b'{"ok": false}'

        def __enter__(self) -> "FakeResponse":
            return self

        def __exit__(self, *args: object) -> None:
            return None

    monkeypatch.setattr("nox_agent.notifications.request.urlopen", lambda req, timeout=0: FakeResponse())
    with pytest.raises(RuntimeError, match="rejected"):
        notifier._send_sync(Incident(title="hello", severity="info"))
