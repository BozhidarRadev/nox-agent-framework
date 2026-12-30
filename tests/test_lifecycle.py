import pytest
from tests.helpers import RecordingAgent

from nox_agent.agent import AgentState, validate_transition
from nox_agent.config import RuntimeConfig
from nox_agent.errors import AgentRegistrationError, LifecycleError
from nox_agent.orchestrator import Orchestrator


def test_lifecycle_transition_table() -> None:
    validate_transition(AgentState.CREATED, AgentState.STARTING)
    with pytest.raises(LifecycleError):
        validate_transition(AgentState.CREATED, AgentState.RUNNING)


def test_duplicate_registration_rejected() -> None:
    orchestrator = Orchestrator(RuntimeConfig(log_json=False))
    orchestrator.register(RecordingAgent("alpha"))
    with pytest.raises(AgentRegistrationError, match="already registered"):
        orchestrator.register(RecordingAgent("alpha"))


@pytest.mark.asyncio
async def test_start_pause_resume_stop() -> None:
    agent = RecordingAgent("alpha", interval_seconds=0.05)
    orchestrator = Orchestrator(RuntimeConfig(log_json=False, heartbeat_timeout_seconds=4))
    orchestrator.register(agent)
    await orchestrator.start()
    await _wait_until(lambda: agent.calls >= 1)
    assert orchestrator.get_state("alpha") is AgentState.RUNNING
    await orchestrator.pause("alpha")
    paused_calls = agent.calls
    await _sleep(0.15)
    assert agent.calls == paused_calls
    assert orchestrator.get_state("alpha") is AgentState.PAUSED
    await orchestrator.resume("alpha")
    await _wait_until(lambda: agent.calls > paused_calls)
    await orchestrator.stop()
    assert orchestrator.get_state("alpha") is AgentState.STOPPED
    assert agent.setup_calls == 1
    assert agent.teardown_calls == 1


async def _sleep(seconds: float) -> None:
    import asyncio

    await asyncio.sleep(seconds)


async def _wait_until(predicate, seconds: float = 2.0) -> None:
    import asyncio
    from time import monotonic

    deadline = monotonic() + seconds
    while monotonic() < deadline:
        if predicate():
            return
        await asyncio.sleep(0.02)
    raise AssertionError("condition not reached before timeout")
