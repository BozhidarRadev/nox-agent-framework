import asyncio
from pathlib import Path

import pytest
from tests.helpers import RecordingAgent
from tests.test_lifecycle import _wait_until

from nox_agent.agent import Agent, AgentContext, AgentState, Task
from nox_agent.config import RetryPolicy, RuntimeConfig
from nox_agent.errors import (
    AgentRegistrationError,
    ConfigurationError,
    DuplicateExecutionError,
    EventDeliveryError,
    LifecycleError,
    TaskRejectedError,
)
from nox_agent.events import Event, EventBus
from nox_agent.health import classify_agent
from nox_agent.lock import InstanceLock
from nox_agent.notifications import CompositeNotifier, Incident, MemoryNotifier, NullNotifier
from nox_agent.orchestrator import Orchestrator
from nox_agent.scheduler import Scheduler


def _config(**overrides) -> RuntimeConfig:
    values = dict(
        log_json=False,
        heartbeat_interval_seconds=0.05,
        heartbeat_timeout_seconds=1.0,
        health_check_interval_seconds=0.05,
        shutdown_timeout_seconds=1.0,
        max_restarts=2,
        restart_retry=RetryPolicy(max_attempts=2, base_delay_seconds=0.01, max_delay_seconds=0.02, jitter_ratio=0),
    )
    values.update(overrides)
    return RuntimeConfig(**values)


@pytest.mark.asyncio
async def test_nested_publish_does_not_deadlock() -> None:
    bus = EventBus(queue_size=1)
    seen: list[str] = []

    async def handler(event: Event) -> None:
        seen.append(event.topic)
        if event.topic == "outer":
            await bus.publish(Event(topic="inner", payload={}))

    bus.subscribe("*", handler)
    delivered = await asyncio.wait_for(bus.publish(Event(topic="outer")), timeout=0.5)
    assert delivered == 1
    assert seen == ["outer", "inner"]


@pytest.mark.asyncio
async def test_create_task_publish_respects_backpressure() -> None:
    bus = EventBus(queue_size=1)
    hold = asyncio.Event()
    child_ran = asyncio.Event()

    async def handler(event: Event) -> None:
        if event.topic == "hold":
            asyncio.create_task(bus.publish(Event(topic="child")))
            await hold.wait()
        if event.topic == "child":
            child_ran.set()

    bus.subscribe("*", handler)
    task = asyncio.create_task(bus.publish(Event(topic="hold")))
    await asyncio.sleep(0.05)
    assert child_ran.is_set() is False
    assert bus.snapshot()["waiting"] >= 1
    hold.set()
    await task
    await asyncio.wait_for(child_ran.wait(), timeout=0.5)
    assert bus.snapshot()["in_flight"] == 0


@pytest.mark.asyncio
async def test_recursive_publish_chain_is_bounded() -> None:
    bus = EventBus(max_publish_depth=4)
    seen = {"count": 0}

    async def handler(event: Event) -> None:
        seen["count"] += 1
        await bus.publish(Event(topic="loop"))

    bus.subscribe("loop", handler)
    delivered = await bus.publish(Event(topic="loop"))
    assert delivered == 1
    assert bus.handler_failures >= 1
    assert seen["count"] == 4
    assert bus.snapshot()["in_flight"] == 0
    with pytest.raises(ConfigurationError):
        EventBus(max_publish_depth=0)

    limited = EventBus(max_publish_depth=1)

    async def again(event: Event) -> None:
        await limited.publish(Event(topic="again"))

    limited.subscribe("again", again)
    await limited.publish(Event(topic="again"))
    assert limited.handler_failures == 1
    limited._max_publish_depth = 0
    with pytest.raises(EventDeliveryError):
        await limited.publish(Event(topic="direct"))


@pytest.mark.asyncio
async def test_event_backpressure_waits_for_a_free_slot() -> None:
    bus = EventBus(queue_size=1)
    started = asyncio.Event()
    release = asyncio.Event()

    async def slow(event: Event) -> None:
        started.set()
        await release.wait()

    bus.subscribe("work", slow)
    first = asyncio.create_task(bus.publish(Event(topic="work")))
    await started.wait()
    second = asyncio.create_task(bus.publish(Event(topic="work")))
    await asyncio.sleep(0.02)
    assert bus.snapshot()["waiting"] >= 1
    release.set()
    await asyncio.gather(first, second)
    assert bus.published == 2
    assert bus.snapshot()["in_flight"] == 0


@pytest.mark.asyncio
async def test_cancelled_publisher_does_not_leak_queue_slot() -> None:
    bus = EventBus(queue_size=1)
    started = asyncio.Event()
    release = asyncio.Event()

    async def slow(event: Event) -> None:
        started.set()
        await release.wait()

    bus.subscribe("work", slow)
    first = asyncio.create_task(bus.publish(Event(topic="work")))
    await started.wait()
    waiting = asyncio.create_task(bus.publish(Event(topic="work")))
    await asyncio.sleep(0.02)
    waiting.cancel()
    with pytest.raises(asyncio.CancelledError):
        await waiting
    assert bus.snapshot()["waiting"] == 0
    release.set()
    await first
    bus.unsubscribe(slow)
    delivered = await asyncio.wait_for(bus.publish(Event(topic="other")), timeout=0.2)
    assert delivered == 0
    assert bus.snapshot()["in_flight"] == 0


@pytest.mark.asyncio
async def test_cancelled_in_flight_publish_releases_slot() -> None:
    bus = EventBus(queue_size=1)
    started = asyncio.Event()

    async def slow(event: Event) -> None:
        started.set()
        await asyncio.sleep(10)

    bus.subscribe("work", slow)
    task = asyncio.create_task(bus.publish(Event(topic="work")))
    await started.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert bus.snapshot()["in_flight"] == 0
    bus.unsubscribe(slow)
    delivered = await asyncio.wait_for(bus.publish(Event(topic="other")), timeout=0.2)
    assert delivered == 0
    assert bus.snapshot()["in_flight"] == 0


@pytest.mark.asyncio
async def test_slow_handler_times_out_and_is_isolated() -> None:
    bus = EventBus(handler_timeout_seconds=0.05)
    seen: list[str] = []

    async def slow(event: Event) -> None:
        await asyncio.sleep(1)

    async def good(event: Event) -> None:
        seen.append(event.topic)

    bus.subscribe("agent.*", slow, subscriber="slow")
    bus.subscribe("agent.*", good, subscriber="good")
    delivered = await bus.publish(Event(topic="agent.started"))
    assert delivered == 1
    assert seen == ["agent.started"]
    assert bus.handler_failures == 1


@pytest.mark.asyncio
async def test_event_history_and_unsubscribe() -> None:
    bus = EventBus()
    received: list[str] = []

    def handler(event: Event) -> None:
        received.append(event.topic)

    bus.subscribe("one", handler, subscriber="alpha")
    await bus.publish(Event(topic="one"))
    assert bus.unsubscribe_subscriber("alpha") == 1
    await bus.publish(Event(topic="one"))
    assert received == ["one"]
    assert len(bus.recent("one")) == 2
    assert bus.recent()[0].topic == "one"
    with pytest.raises(ConfigurationError):
        Event(topic="")
    with pytest.raises(ConfigurationError):
        EventBus(queue_size=0)
    with pytest.raises(ConfigurationError):
        EventBus(handler_timeout_seconds=0)
    with pytest.raises(ConfigurationError):
        bus.subscribe("", handler)


@pytest.mark.asyncio
async def test_idempotent_lifecycle_and_restart_after_stop() -> None:
    agent = RecordingAgent("alpha", interval_seconds=0.05)
    orchestrator = Orchestrator(_config())
    orchestrator.register(agent)
    await orchestrator.start()
    await _wait_until(lambda: orchestrator.get_state("alpha") is AgentState.RUNNING)
    await orchestrator.pause("alpha")
    await orchestrator.pause("alpha")
    assert orchestrator.get_state("alpha") is AgentState.PAUSED
    await orchestrator.resume("alpha")
    await orchestrator.resume("alpha")
    assert orchestrator.get_state("alpha") is AgentState.RUNNING
    await orchestrator.stop()
    await orchestrator.stop()
    assert orchestrator.get_state("alpha") is AgentState.STOPPED
    await orchestrator.start()
    await _wait_until(lambda: orchestrator.get_state("alpha") is AgentState.RUNNING)
    await orchestrator.stop()
    assert agent.setup_calls == 2
    assert agent.teardown_calls == 2


@pytest.mark.asyncio
async def test_submit_rejected_when_agent_is_not_accepting_work() -> None:
    orchestrator = Orchestrator(_config())
    orchestrator.register(RecordingAgent("worker"))
    with pytest.raises(TaskRejectedError):
        await orchestrator.submit(Task(task_id="early", agent="worker"))
    await orchestrator.start()
    await _wait_until(lambda: orchestrator.get_state("worker") is AgentState.RUNNING)
    await orchestrator.stop()
    with pytest.raises(TaskRejectedError):
        await orchestrator.submit(Task(task_id="late", agent="worker"))


@pytest.mark.asyncio
async def test_task_timeout_is_reported() -> None:
    class SlowTaskAgent(Agent):
        name = "slow"
        interval_seconds = 0.2

        async def run_once(self, ctx: AgentContext) -> str:
            return "ok"

        async def handle_task(self, task: Task, ctx: AgentContext) -> str:
            await asyncio.sleep(1)
            return "late"

    orchestrator = Orchestrator(_config(task_timeout_seconds=0.05))
    orchestrator.register(SlowTaskAgent())
    await orchestrator.start()
    await _wait_until(lambda: orchestrator.get_state("slow") is AgentState.RUNNING)
    with pytest.raises(TimeoutError):
        await orchestrator.submit(Task(task_id="t1", agent="slow"))
    assert orchestrator.metrics.agent("slow").tasks_failed == 1
    await orchestrator.stop()


@pytest.mark.asyncio
async def test_concurrent_distinct_tasks_can_run() -> None:
    class EchoAgent(Agent):
        name = "echo"
        interval_seconds = 0.2

        async def run_once(self, ctx: AgentContext) -> str:
            return "cycle"

        async def handle_task(self, task: Task, ctx: AgentContext) -> str:
            await asyncio.sleep(0.02)
            return str(task.payload["n"])

    orchestrator = Orchestrator(_config())
    orchestrator.register(EchoAgent())
    await orchestrator.start()
    await _wait_until(lambda: orchestrator.get_state("echo") is AgentState.RUNNING)
    results = await asyncio.gather(
        orchestrator.submit(Task(task_id="a", agent="echo", payload={"n": 1})),
        orchestrator.submit(Task(task_id="b", agent="echo", payload={"n": 2})),
    )
    assert set(results) == {"1", "2"}
    await orchestrator.stop()


@pytest.mark.asyncio
async def test_duplicate_in_flight_task_is_rejected() -> None:
    started = asyncio.Event()
    release = asyncio.Event()

    class BlockingAgent(Agent):
        name = "block"
        interval_seconds = 0.2

        async def run_once(self, ctx: AgentContext) -> str:
            return "cycle"

        async def handle_task(self, task: Task, ctx: AgentContext) -> str:
            started.set()
            await release.wait()
            return "done"

    orchestrator = Orchestrator(_config())
    orchestrator.register(BlockingAgent())
    await orchestrator.start()
    await _wait_until(lambda: orchestrator.get_state("block") is AgentState.RUNNING)
    first = asyncio.create_task(orchestrator.submit(Task(task_id="same", agent="block")))
    await started.wait()
    with pytest.raises(DuplicateExecutionError):
        await orchestrator.submit(Task(task_id="same", agent="block"))
    release.set()
    assert await first == "done"
    await orchestrator.stop()


@pytest.mark.asyncio
async def test_shutdown_during_active_cycle_cancels_cleanly() -> None:
    agent = RecordingAgent("hang", interval_seconds=0.05, hang_seconds=5)
    orchestrator = Orchestrator(_config(shutdown_timeout_seconds=0.1))
    orchestrator.register(agent)
    await orchestrator.start()
    await _wait_until(lambda: agent.calls >= 1)
    await orchestrator.stop()
    assert orchestrator.get_state("hang") is AgentState.STOPPED
    assert agent.teardown_calls == 1
    assert orchestrator.running is False


@pytest.mark.asyncio
async def test_shutdown_during_recovery_backoff() -> None:
    agent = RecordingAgent("flaky", interval_seconds=0.05, fail_times=100)
    orchestrator = Orchestrator(
        _config(
            restart_retry=RetryPolicy(max_attempts=3, base_delay_seconds=2, max_delay_seconds=2, jitter_ratio=0),
            max_restarts=3,
        )
    )
    orchestrator.register(agent)
    await orchestrator.start()
    await _wait_until(lambda: orchestrator.get_state("flaky") is AgentState.RECOVERING, seconds=2)
    await orchestrator.stop()
    assert orchestrator.get_state("flaky") is AgentState.STOPPED
    assert orchestrator.running is False


@pytest.mark.asyncio
async def test_stalled_agent_is_detected() -> None:
    agent = RecordingAgent("slow", interval_seconds=0.05, hang_seconds=0.4)
    notifier = MemoryNotifier()
    orchestrator = Orchestrator(_config(stall_timeout_seconds=0.1), notifier=notifier)
    orchestrator.register(agent)
    await orchestrator.start()
    await _wait_until(lambda: any(item.title == "Stalled agent" for item in notifier.incidents), seconds=2)
    health = orchestrator.health()
    assert health["agents"][0]["stalled"] is True
    assert health["agents"][0]["status"] == "unhealthy"
    await orchestrator.stop()


@pytest.mark.asyncio
async def test_stale_heartbeat_is_reported_once() -> None:
    agent = RecordingAgent("alpha", interval_seconds=0.05)
    notifier = MemoryNotifier()
    orchestrator = Orchestrator(_config(), notifier=notifier)
    orchestrator.register(agent)
    await orchestrator.start()
    await _wait_until(lambda: orchestrator.get_state("alpha") is AgentState.RUNNING)
    orchestrator.heartbeats.stale_agents = lambda now=None: ["alpha"]  # type: ignore[method-assign]
    await _wait_until(lambda: any(item.title == "Stale heartbeat" for item in notifier.incidents), seconds=2)
    stale_count = sum(1 for item in notifier.incidents if item.title == "Stale heartbeat")
    await asyncio.sleep(0.12)
    assert sum(1 for item in notifier.incidents if item.title == "Stale heartbeat") == stale_count
    await orchestrator.stop()


@pytest.mark.asyncio
async def test_restart_budget_exhaustion_isolates_agent() -> None:
    broken = RecordingAgent("broken", interval_seconds=0.05, fail_times=100, recover=True)
    healthy = RecordingAgent("healthy", interval_seconds=0.05)
    orchestrator = Orchestrator(_config(max_restarts=1))
    orchestrator.register(healthy)
    orchestrator.register(broken)
    await orchestrator.start()
    await _wait_until(lambda: orchestrator.get_state("broken") is AgentState.FAILED, seconds=3)
    calls = healthy.calls
    await _wait_until(lambda: healthy.calls > calls)
    assert orchestrator.get_state("healthy") is AgentState.RUNNING
    await orchestrator.stop()


@pytest.mark.asyncio
async def test_isolation_disabled_stops_runtime() -> None:
    broken = RecordingAgent("broken", interval_seconds=0.05, fail_times=100, recover=False)
    healthy = RecordingAgent("healthy", interval_seconds=0.05)
    orchestrator = Orchestrator(_config(isolate_failures=False, recover_failed_agents=False))
    orchestrator.register(healthy)
    orchestrator.register(broken)
    await orchestrator.start()
    await _wait_until(lambda: orchestrator.running is False, seconds=3)
    assert orchestrator.get_state("broken") is AgentState.STOPPED
    assert orchestrator.get_state("healthy") is AgentState.STOPPED


@pytest.mark.asyncio
async def test_cycle_timeout_triggers_recovery_path() -> None:
    agent = RecordingAgent("slow", interval_seconds=0.05, hang_seconds=1, recover=False)
    orchestrator = Orchestrator(_config(cycle_timeout_seconds=0.05, recover_failed_agents=False))
    orchestrator.register(agent)
    await orchestrator.start()
    await _wait_until(lambda: orchestrator.get_state("slow") is AgentState.FAILED, seconds=2)
    await orchestrator.stop()


@pytest.mark.asyncio
async def test_start_requires_agents_and_rejects_double_start() -> None:
    orchestrator = Orchestrator(_config())
    with pytest.raises(AgentRegistrationError):
        await orchestrator.start()
    orchestrator.register(RecordingAgent("alpha"))
    await orchestrator.start()
    with pytest.raises(LifecycleError):
        await orchestrator.start()
    with pytest.raises(AgentRegistrationError):
        orchestrator.register(RecordingAgent("beta"))
    await orchestrator.stop()


@pytest.mark.asyncio
async def test_pause_requires_running_orchestrator() -> None:
    orchestrator = Orchestrator(_config())
    orchestrator.register(RecordingAgent("alpha"))
    with pytest.raises(LifecycleError):
        await orchestrator.pause("alpha")
    with pytest.raises(LifecycleError):
        await orchestrator.resume("alpha")


@pytest.mark.asyncio
async def test_failed_dependency_isolates_dependent_agent() -> None:
    parent = RecordingAgent("parent", interval_seconds=0.05, fail_times=100, recover=False)
    child = RecordingAgent("child", interval_seconds=0.05, depends_on=("parent",))
    orchestrator = Orchestrator(_config(recover_failed_agents=False))
    orchestrator.register(parent)
    orchestrator.register(child)
    await orchestrator.start()
    await _wait_until(lambda: orchestrator.get_state("parent") is AgentState.FAILED, seconds=2)
    await _wait_until(lambda: orchestrator.get_state("child") is AgentState.FAILED, seconds=2)
    await orchestrator.stop()


@pytest.mark.asyncio
async def test_run_until_idle_stops_when_agents_fail() -> None:
    agent = RecordingAgent("broken", interval_seconds=0.05, fail_times=100, recover=False)
    orchestrator = Orchestrator(_config(recover_failed_agents=False))
    orchestrator.register(agent)
    await orchestrator.run_until_idle(timeout_seconds=2)
    assert orchestrator.get_state("broken") is AgentState.STOPPED
    assert orchestrator.running is False


def test_lock_context_manager_and_idempotent_release(tmp_path: Path) -> None:
    path = tmp_path / "runtime.lock"
    lock = InstanceLock(path)
    lock.release()
    with lock:
        assert lock.held is True
        lock.acquire()
    assert lock.held is False


def test_completed_task_limit_is_bounded() -> None:
    scheduler = Scheduler(completed_limit=2)
    for index in range(3):
        scheduler.schedule_once("worker", task_id=f"job-{index}")
        item = [entry for entry in scheduler.due() if entry.task.task_id == f"job-{index}"][0]
        scheduler.complete(item)
    scheduler.schedule_once("worker", task_id="job-0")
    with pytest.raises(ConfigurationError):
        Scheduler(completed_limit=0)


def test_stalled_health_classification() -> None:
    status = classify_agent(
        state=AgentState.RUNNING,
        stale=False,
        consecutive_failures=0,
        max_restarts=3,
        stalled=True,
    )
    assert status == "unhealthy"


@pytest.mark.asyncio
async def test_null_notifier_and_composite_continue_after_failure() -> None:
    await NullNotifier().send(Incident(title="noop", severity="info"))
    memory = MemoryNotifier()

    class Boom:
        async def send(self, incident: Incident) -> None:
            raise RuntimeError("nope")

    notifier = CompositeNotifier([Boom(), memory])
    await notifier.send(Incident(title="hello", severity="warning", agent="alpha"))
    assert notifier.failures == 1
    assert memory.incidents[0].title == "hello"
    assert "agent=alpha" in memory.incidents[0].render()
