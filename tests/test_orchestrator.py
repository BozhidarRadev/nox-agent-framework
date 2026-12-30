import pytest
from tests.helpers import RecordingAgent
from tests.test_lifecycle import _wait_until

from nox_agent.agent import AgentState, Task
from nox_agent.config import RetryPolicy, RuntimeConfig
from nox_agent.errors import DuplicateExecutionError
from nox_agent.notifications import MemoryNotifier
from nox_agent.orchestrator import Orchestrator


def _config(**overrides) -> RuntimeConfig:
    values = dict(
        log_json=False,
        heartbeat_interval_seconds=0.05,
        heartbeat_timeout_seconds=1.0,
        health_check_interval_seconds=0.05,
        shutdown_timeout_seconds=2.0,
        max_restarts=2,
        restart_retry=RetryPolicy(max_attempts=2, base_delay_seconds=0.01, max_delay_seconds=0.02, jitter_ratio=0),
    )
    values.update(overrides)
    return RuntimeConfig(**values)


@pytest.mark.asyncio
async def test_task_execution_and_duplicate_protection() -> None:
    agent = RecordingAgent("worker")
    orchestrator = Orchestrator(_config())
    orchestrator.register(agent)
    await orchestrator.start()
    await _wait_until(lambda: orchestrator.get_state("worker") is AgentState.RUNNING)
    task = Task(task_id="job-1", agent="worker", payload={"n": 1})
    result = await orchestrator.submit(task)
    assert result["agent"] == "worker"
    with pytest.raises(DuplicateExecutionError):
        await orchestrator.submit(task)
    await orchestrator.stop()


@pytest.mark.asyncio
async def test_failure_isolation_keeps_healthy_agent_running() -> None:
    healthy = RecordingAgent("healthy", interval_seconds=0.05)
    broken = RecordingAgent("broken", interval_seconds=0.05, fail_times=100, recover=True)
    notifier = MemoryNotifier()
    orchestrator = Orchestrator(_config(max_restarts=1), notifier=notifier)
    orchestrator.register(healthy)
    orchestrator.register(broken)
    await orchestrator.start()
    await _wait_until(lambda: orchestrator.get_state("broken") is AgentState.FAILED, seconds=3)
    healthy_calls = healthy.calls
    await _wait_until(lambda: healthy.calls > healthy_calls, seconds=2)
    assert orchestrator.get_state("healthy") is AgentState.RUNNING
    assert notifier.incidents
    await orchestrator.stop()


@pytest.mark.asyncio
async def test_recovery_after_transient_failures() -> None:
    flaky = RecordingAgent("flaky", interval_seconds=0.05, fail_times=2)
    orchestrator = Orchestrator(_config(max_restarts=3))
    orchestrator.register(flaky)
    await orchestrator.start()
    await _wait_until(lambda: flaky.calls >= 3 and len(flaky.results) >= 1, seconds=3)
    assert orchestrator.get_state("flaky") is AgentState.RUNNING
    assert flaky.results
    await orchestrator.stop()


@pytest.mark.asyncio
async def test_event_subscription_between_agents() -> None:
    producer = RecordingAgent("producer", interval_seconds=0.05)
    consumer = RecordingAgent("consumer", interval_seconds=0.2, subscriptions=("producer.done",))
    orchestrator = Orchestrator(_config())
    orchestrator.register(producer)
    orchestrator.register(consumer)
    await orchestrator.start()
    await _wait_until(lambda: len(consumer.events) >= 1, seconds=2)
    assert consumer.events[0].topic == "producer.done"
    await orchestrator.stop()


@pytest.mark.asyncio
async def test_graceful_shutdown_runs_teardown() -> None:
    agent = RecordingAgent("alpha", interval_seconds=0.05)
    orchestrator = Orchestrator(_config())
    orchestrator.register(agent)
    await orchestrator.run(duration_seconds=0.2)
    assert agent.teardown_calls == 1
    assert orchestrator.get_state("alpha") is AgentState.STOPPED
    assert orchestrator.running is False


@pytest.mark.asyncio
async def test_heartbeat_records_progress() -> None:
    agent = RecordingAgent("alpha", interval_seconds=0.05)
    orchestrator = Orchestrator(_config())
    orchestrator.register(agent)
    await orchestrator.start()
    await _wait_until(lambda: (orchestrator.heartbeats.age("alpha") or 99) < 0.5)
    snapshot = orchestrator.heartbeats.snapshot()
    assert snapshot["alpha"]["beats"] >= 1
    assert snapshot["alpha"]["stale"] is False
    await orchestrator.stop()


@pytest.mark.asyncio
async def test_dependency_waits_for_required_agent() -> None:
    first = RecordingAgent("first", interval_seconds=0.05)
    second = RecordingAgent("second", interval_seconds=0.05, depends_on=("first",))
    orchestrator = Orchestrator(_config())
    orchestrator.register(first)
    orchestrator.register(second)
    await orchestrator.start()
    await _wait_until(lambda: second.calls >= 1, seconds=2)
    assert first.calls >= 1
    await orchestrator.stop()
