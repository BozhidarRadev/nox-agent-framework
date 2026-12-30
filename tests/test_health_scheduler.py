import pytest

from nox_agent.agent import AgentState
from nox_agent.errors import ConfigurationError, DuplicateExecutionError
from nox_agent.health import classify_agent, health_summary, worst_status
from nox_agent.scheduler import Scheduler


def test_health_classification() -> None:
    assert worst_status() == "unknown"
    assert worst_status("healthy", "degraded") == "degraded"
    assert classify_agent(state=AgentState.FAILED, stale=False, consecutive_failures=0, max_restarts=3) == "unhealthy"
    assert classify_agent(state=AgentState.CREATED, stale=False, consecutive_failures=0, max_restarts=3) == "unknown"
    assert classify_agent(state=AgentState.RUNNING, stale=True, consecutive_failures=0, max_restarts=3) == "unhealthy"
    assert classify_agent(state=AgentState.RUNNING, stale=False, consecutive_failures=4, max_restarts=3) == "unhealthy"
    recovering = classify_agent(state=AgentState.RECOVERING, stale=False, consecutive_failures=1, max_restarts=3)
    assert recovering == "degraded"
    assert classify_agent(state=AgentState.PAUSED, stale=False, consecutive_failures=0, max_restarts=3) == "degraded"
    assert classify_agent(state=AgentState.RUNNING, stale=False, consecutive_failures=0, max_restarts=3) == "healthy"
    summary = health_summary([{"status": "healthy"}, {"status": "unhealthy"}])
    assert summary["status"] == "unhealthy"
    assert summary["counts"]["unhealthy"] == 1


def test_scheduler_interval_and_duplicate_once() -> None:
    scheduler = Scheduler()
    scheduler.schedule_interval("worker", 0.5)
    first = scheduler.due()
    assert len(first) == 1
    scheduler.complete(first[0])
    assert scheduler.pending_count() == 1
    task = scheduler.schedule_once("worker", task_id="once-1")
    due = scheduler.due()
    once = [item for item in due if item.task.task_id == "once-1"][0]
    scheduler.complete(once)
    with pytest.raises(DuplicateExecutionError):
        scheduler.schedule_once("worker", task_id="once-1")
    with pytest.raises(ConfigurationError):
        scheduler.schedule_interval("worker", 0)
    with pytest.raises(ConfigurationError):
        scheduler.schedule_once("worker", delay_seconds=-1)
    scheduler.fail(first[0], retry_delay=0.1)
    assert task.agent == "worker"
