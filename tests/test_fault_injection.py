import asyncio

import pytest
from tests.helpers import RecordingAgent
from tests.test_lifecycle import _wait_until

from nox_agent.agent import Agent, AgentContext, AgentState
from nox_agent.config import RetryPolicy, RuntimeConfig
from nox_agent.events import Event
from nox_agent.notifications import Incident, MemoryNotifier
from nox_agent.orchestrator import Orchestrator


def _config(**overrides) -> RuntimeConfig:
    values = dict(
        log_json=False,
        heartbeat_interval_seconds=0.05,
        heartbeat_timeout_seconds=0.4,
        health_check_interval_seconds=0.05,
        shutdown_timeout_seconds=1.0,
        max_restarts=1,
        restart_retry=RetryPolicy(max_attempts=2, base_delay_seconds=0.05, max_delay_seconds=0.05, jitter_ratio=0),
    )
    values.update(overrides)
    return RuntimeConfig(**values)


@pytest.mark.asyncio
async def test_unexpected_setup_crash_fails_agent() -> None:
    class CrashAgent(Agent):
        name = "crash"
        interval_seconds = 0.05
        recover = False

        async def setup(self, ctx: AgentContext) -> None:
            raise RuntimeError("setup exploded")

        async def run_once(self, ctx: AgentContext) -> None:
            return None

    healthy = RecordingAgent("healthy", interval_seconds=0.05)
    orchestrator = Orchestrator(_config(recover_failed_agents=False))
    orchestrator.register(CrashAgent())
    orchestrator.register(healthy)
    await orchestrator.start()
    await _wait_until(lambda: orchestrator.get_state("crash") is AgentState.FAILED, seconds=2)
    await _wait_until(lambda: healthy.calls >= 1)
    assert orchestrator.get_state("healthy") is AgentState.RUNNING
    await orchestrator.stop()


@pytest.mark.asyncio
async def test_slow_event_handler_does_not_block_runtime_forever() -> None:
    class SlowConsumer(Agent):
        name = "consumer"
        interval_seconds = 0.2
        subscriptions = ("producer.done",)

        async def run_once(self, ctx: AgentContext) -> str:
            return "idle"

        async def on_event(self, event: Event, ctx: AgentContext) -> None:
            await asyncio.sleep(1)

    producer = RecordingAgent("producer", interval_seconds=0.05)
    orchestrator = Orchestrator(_config(event_handler_timeout_seconds=0.05))
    orchestrator.register(producer)
    orchestrator.register(SlowConsumer())
    await orchestrator.start()
    await _wait_until(lambda: orchestrator.events.handler_failures >= 1, seconds=2)
    assert orchestrator.get_state("producer") is AgentState.RUNNING
    await orchestrator.stop()


@pytest.mark.asyncio
async def test_failed_notification_delivery_is_counted() -> None:
    class Boom:
        async def send(self, incident: Incident) -> None:
            raise RuntimeError("notify failed")

    agent = RecordingAgent("alpha", interval_seconds=0.05, fail_times=1)
    orchestrator = Orchestrator(_config(), notifier=Boom())
    orchestrator.register(agent)
    await orchestrator.start()
    await _wait_until(
        lambda: orchestrator.metrics.snapshot()["counters"].get("notification_failures", 0) >= 1, seconds=2
    )
    assert orchestrator.get_state("alpha") in {AgentState.RUNNING, AgentState.RECOVERING}
    await orchestrator.stop()


@pytest.mark.asyncio
async def test_repeated_recovery_failures_exhaust_budget() -> None:
    agent = RecordingAgent("broken", interval_seconds=0.05, fail_times=100, recover=True)
    notifier = MemoryNotifier()
    orchestrator = Orchestrator(_config(max_restarts=2), notifier=notifier)
    orchestrator.register(agent)
    await orchestrator.start()
    await _wait_until(lambda: orchestrator.get_state("broken") is AgentState.FAILED, seconds=3)
    assert orchestrator.metrics.agent("broken").restarts == 2
    await orchestrator.stop()


@pytest.mark.asyncio
async def test_signal_stop_request_shuts_down_runtime() -> None:
    agent = RecordingAgent("alpha", interval_seconds=0.05)
    orchestrator = Orchestrator(_config())
    orchestrator.register(agent)
    await orchestrator.start()
    await _wait_until(lambda: orchestrator.get_state("alpha") is AgentState.RUNNING)
    orchestrator._request_stop_from_signal()
    await _wait_until(lambda: orchestrator.running is False, seconds=2)
    assert orchestrator.get_state("alpha") is AgentState.STOPPED


@pytest.mark.asyncio
async def test_unexpected_agent_task_exit_is_isolated() -> None:
    healthy = RecordingAgent("healthy", interval_seconds=0.05)
    victim = RecordingAgent("victim", interval_seconds=0.05)
    orchestrator = Orchestrator(_config())
    orchestrator.register(healthy)
    orchestrator.register(victim)
    await orchestrator.start()
    await _wait_until(lambda: orchestrator.get_state("victim") is AgentState.RUNNING)
    handle = orchestrator._handle("victim")
    task = handle.task
    assert task is not None
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)
    handle.state = AgentState.RUNNING
    handle.task = task
    await _wait_until(lambda: orchestrator.get_state("victim") is AgentState.FAILED, seconds=2)
    calls = healthy.calls
    await _wait_until(lambda: healthy.calls > calls)
    assert orchestrator.get_state("healthy") is AgentState.RUNNING
    await orchestrator.stop()
