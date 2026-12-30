"""Central agent orchestration, lifecycle control, and failure isolation."""

from __future__ import annotations

import asyncio
import signal
from collections import OrderedDict
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from time import monotonic
from typing import Any

from nox_agent.agent import (
    Agent,
    AgentContext,
    AgentState,
    Task,
    validate_transition,
)
from nox_agent.config import RuntimeConfig
from nox_agent.errors import (
    AgentRegistrationError,
    DependencyError,
    DuplicateExecutionError,
    LifecycleError,
    TaskRejectedError,
)
from nox_agent.events import Event, EventBus
from nox_agent.health import classify_agent, health_summary
from nox_agent.heartbeat import HeartbeatMonitor
from nox_agent.lock import InstanceLock
from nox_agent.logging import StructuredLogger, configure_logging, get_logger
from nox_agent.metrics import MetricsRegistry
from nox_agent.notifications import (
    CompositeNotifier,
    Incident,
    LoggingNotifier,
    Notifier,
)
from nox_agent.recovery import decide_recovery
from nox_agent.scheduler import InFlightGuard, Scheduler


@dataclass
class AgentHandle:
    agent: Agent
    state: AgentState = AgentState.CREATED
    cycle: int = 0
    consecutive_failures: int = 0
    restarts: int = 0
    last_error: str | None = None
    last_result: Any = None
    task: asyncio.Task[None] | None = None
    pause_gate: asyncio.Event = field(default_factory=asyncio.Event)
    cycle_lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    started_at: float | None = None
    cycle_started_at: float | None = None
    stale_reported: bool = False
    stall_reported: bool = False

    def __post_init__(self) -> None:
        self.pause_gate.set()


class Orchestrator:
    """Register agents, run them concurrently, and keep failures isolated."""

    def __init__(
        self,
        config: RuntimeConfig | None = None,
        *,
        notifier: Notifier | None = None,
        logger: StructuredLogger | None = None,
    ) -> None:
        self.config = config or RuntimeConfig()
        self.logger = logger or configure_logging(level=self.config.log_level, json_output=self.config.log_json)
        self.events = EventBus(
            queue_size=self.config.event_queue_size,
            logger=get_logger("events"),
            handler_timeout_seconds=self.config.event_handler_timeout_seconds,
        )
        self.metrics = MetricsRegistry()
        self.heartbeats = HeartbeatMonitor(self.config.heartbeat_timeout_seconds)
        self.scheduler = Scheduler(completed_limit=self.config.completed_task_limit)
        self.notifier = notifier or CompositeNotifier([LoggingNotifier(self.logger)], logger=self.logger)
        self._agents: dict[str, AgentHandle] = {}
        self._stop = asyncio.Event()
        self._running = False
        self._lock: InstanceLock | None = None
        self._monitor_task: asyncio.Task[None] | None = None
        self._heartbeat_task: asyncio.Task[None] | None = None
        self._task_guard = InFlightGuard()
        self._completed_tasks: OrderedDict[str, None] = OrderedDict()
        self._signal_installed = False
        self._stopping = False
        self._stop_finished = asyncio.Event()
        self._stop_finished.set()
        self._shutdown_task: asyncio.Task[None] | None = None

    @property
    def running(self) -> bool:
        return self._running

    def register(self, agent: Agent) -> None:
        if self._running:
            raise AgentRegistrationError("Cannot register agents after the orchestrator has started")
        if not isinstance(agent, Agent):
            raise AgentRegistrationError("Only Agent instances can be registered")
        if agent.name in self._agents:
            raise AgentRegistrationError(f"Agent {agent.name!r} is already registered")
        self._agents[agent.name] = AgentHandle(agent=agent)
        self.logger.info("agent registered", agent=agent.name)

    def get_state(self, name: str) -> AgentState:
        return self._handle(name).state

    def registered_agents(self) -> tuple[str, ...]:
        return tuple(self._agents)

    def _handle(self, name: str) -> AgentHandle:
        try:
            return self._agents[name]
        except KeyError as error:
            raise AgentRegistrationError(f"Unknown agent {name!r}") from error

    def _transition(self, handle: AgentHandle, target: AgentState) -> None:
        validate_transition(handle.state, target)
        previous = handle.state
        handle.state = target
        self.logger.info("lifecycle", agent=handle.agent.name, previous=previous.value, state=target.value)

    def _interval(self, agent: Agent) -> float:
        return agent.interval_seconds or self.config.default_agent_interval_seconds

    def _context(self, handle: AgentHandle) -> AgentContext:
        return AgentContext(
            agent_name=handle.agent.name,
            cycle=handle.cycle,
            events=self.events,
            metrics=self.metrics.agent(handle.agent.name),
            logger=self.logger.bind(agent=handle.agent.name),
        )

    def _dependencies_ready(self, handle: AgentHandle) -> bool:
        for dependency in handle.agent.depends_on:
            other = self._agents.get(dependency)
            if other is None:
                raise DependencyError(f"Agent {handle.agent.name!r} depends on unknown agent {dependency!r}")
            if other.state is AgentState.FAILED:
                raise DependencyError(f"Agent {handle.agent.name!r} blocked because dependency {dependency!r} failed")
            if other.state not in {AgentState.RUNNING, AgentState.PAUSED}:
                return False
        return True

    def _reset_handle_for_start(self, handle: AgentHandle) -> None:
        handle.cycle = 0
        handle.consecutive_failures = 0
        handle.restarts = 0
        handle.last_error = None
        handle.last_result = None
        handle.task = None
        handle.started_at = None
        handle.cycle_started_at = None
        handle.stale_reported = False
        handle.stall_reported = False
        handle.pause_gate.set()
        self.events.unsubscribe_subscriber(handle.agent.name)

    async def start(self) -> None:
        if self._running:
            raise LifecycleError("Orchestrator is already running")
        if not self._agents:
            raise AgentRegistrationError("Register at least one agent before starting")
        self._validate_dependencies()
        try:
            if self.config.lock_path is not None:
                self._lock = InstanceLock(self.config.lock_path)
                self._lock.acquire()
            self._stop = asyncio.Event()
            self._running = True
            self._install_signals()
            for handle in self._agents.values():
                self._reset_handle_for_start(handle)
                handle.task = asyncio.create_task(self._run_agent(handle), name=f"agent:{handle.agent.name}")
            self._heartbeat_task = asyncio.create_task(self._heartbeat_loop(), name="heartbeat")
            self._monitor_task = asyncio.create_task(self._health_loop(), name="health")
            self.logger.info("orchestrator started", agents=list(self._agents))
            await self.events.publish(Event(topic="runtime.started", payload={"agents": list(self._agents)}))
        except BaseException:
            await self.stop()
            raise

    def _validate_dependencies(self) -> None:
        names = set(self._agents)
        for handle in self._agents.values():
            missing = [name for name in handle.agent.depends_on if name not in names]
            if missing:
                raise DependencyError(f"Agent {handle.agent.name!r} depends on unregistered agents: {missing}")
            if handle.agent.name in handle.agent.depends_on:
                raise DependencyError(f"Agent {handle.agent.name!r} cannot depend on itself")

    def _install_signals(self) -> None:
        if self._signal_installed:
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, self._request_stop_from_signal)
            except (NotImplementedError, RuntimeError, ValueError):
                continue
        self._signal_installed = True

    def _request_stop_from_signal(self) -> None:
        self._stop.set()
        if not self._running:
            return
        if self._shutdown_task is None or self._shutdown_task.done():
            self._shutdown_task = asyncio.create_task(self.stop(), name="runtime-stop")

    async def run(self, *, duration_seconds: float | None = None) -> None:
        await self.start()
        try:
            if duration_seconds is None:
                await self._stop.wait()
            else:
                try:
                    await asyncio.wait_for(self._stop.wait(), timeout=duration_seconds)
                except TimeoutError:
                    pass
        finally:
            await self.stop()

    async def run_until_idle(self, *, timeout_seconds: float = 5.0) -> None:
        """Run until every agent is stopped or failed, or the timeout expires."""
        await self.start()
        deadline = monotonic() + timeout_seconds
        try:
            while monotonic() < deadline:
                states = {handle.state for handle in self._agents.values()}
                if states <= {AgentState.STOPPED, AgentState.FAILED}:
                    break
                await asyncio.sleep(0.02)
        finally:
            await self.stop()

    async def pause(self, name: str) -> None:
        handle = self._handle(name)
        if handle.state is AgentState.PAUSED:
            return
        if not self._running:
            raise LifecycleError(f"Cannot pause agent {name!r} while the orchestrator is stopped")
        self._transition(handle, AgentState.PAUSED)
        handle.pause_gate.clear()
        await self.events.publish(Event(topic="agent.paused", payload={"agent": name}, source=name))

    async def resume(self, name: str) -> None:
        handle = self._handle(name)
        if handle.state is AgentState.RUNNING:
            return
        if not self._running:
            raise LifecycleError(f"Cannot resume agent {name!r} while the orchestrator is stopped")
        self._transition(handle, AgentState.RUNNING)
        handle.pause_gate.set()
        await self.events.publish(Event(topic="agent.resumed", payload={"agent": name}, source=name))

    def _remember_completed_task(self, task_id: str) -> None:
        self._completed_tasks[task_id] = None
        self._completed_tasks.move_to_end(task_id)
        while len(self._completed_tasks) > self.config.completed_task_limit:
            self._completed_tasks.popitem(last=False)

    async def submit(self, task: Task) -> Any:
        """Route a task to a registered agent with duplicate-execution protection."""
        handle = self._handle(task.agent)
        if handle.state not in {AgentState.RUNNING, AgentState.PAUSED}:
            raise TaskRejectedError(
                f"Agent {task.agent!r} cannot accept task {task.task_id!r} while {handle.state.value}"
            )
        if task.task_id in self._completed_tasks:
            raise DuplicateExecutionError(f"Task {task.task_id!r} already completed")
        if not self._task_guard.acquire(task.task_id):
            raise DuplicateExecutionError(f"Task {task.task_id!r} is already running")
        try:
            for dependency in task.depends_on:
                if dependency not in self._completed_tasks:
                    raise DependencyError(f"Task {task.task_id!r} depends on incomplete task {dependency!r}")
            ctx = self._context(handle)
            if self.config.task_timeout_seconds is None:
                result = await handle.agent.handle_task(task, ctx)
            else:
                result = await asyncio.wait_for(
                    handle.agent.handle_task(task, ctx),
                    timeout=self.config.task_timeout_seconds,
                )
            handle.last_result = result
            self.metrics.agent(handle.agent.name).tasks_completed += 1
            self._remember_completed_task(task.task_id)
            await self.events.publish(
                Event(topic="task.completed", payload={"task_id": task.task_id, "agent": task.agent}, source=task.agent)
            )
            return result
        except Exception as error:
            self.metrics.agent(handle.agent.name).tasks_failed += 1
            handle.last_error = type(error).__name__
            self.logger.error(
                "task failed",
                agent=handle.agent.name,
                task_id=task.task_id,
                error_type=type(error).__name__,
            )
            await self.events.publish(
                Event(
                    topic="task.failed",
                    payload={"task_id": task.task_id, "agent": task.agent, "error_type": type(error).__name__},
                    source=task.agent,
                )
            )
            raise
        finally:
            self._task_guard.release(task.task_id)

    async def stop(self) -> None:
        if self._stopping:
            await self._stop_finished.wait()
            return
        idle_states = {AgentState.CREATED, AgentState.STOPPED}
        if not self._running and all(handle.state in idle_states for handle in self._agents.values()):
            if self._lock is not None:
                self._lock.release()
                self._lock = None
            return
        self._stopping = True
        self._stop_finished.clear()
        try:
            await self._stop_runtime()
        finally:
            self._stopping = False
            self._stop_finished.set()

    async def _stop_runtime(self) -> None:
        self._stop.set()
        self.logger.info("orchestrator stopping")
        for handle in self._agents.values():
            handle.pause_gate.set()
            stoppable = {
                AgentState.RUNNING,
                AgentState.PAUSED,
                AgentState.RECOVERING,
                AgentState.STARTING,
                AgentState.FAILED,
            }
            if handle.state in stoppable:
                try:
                    if handle.state is AgentState.FAILED:
                        self._transition(handle, AgentState.STOPPING)
                    elif handle.state is not AgentState.STOPPING:
                        self._transition(handle, AgentState.STOPPING)
                except LifecycleError:
                    handle.state = AgentState.STOPPING
        current = asyncio.current_task()
        tasks = [handle.task for handle in self._agents.values() if handle.task is not None]
        extras = [task for task in (self._heartbeat_task, self._monitor_task) if task is not None]
        pending = [task for task in tasks + extras if task is not current]
        if pending:
            done, still_pending = await asyncio.wait(pending, timeout=self.config.shutdown_timeout_seconds)
            for task in still_pending:
                task.cancel()
            if still_pending:
                await asyncio.gather(*still_pending, return_exceptions=True)
        for handle in self._agents.values():
            if handle.state is not AgentState.STOPPED:
                try:
                    if handle.state is not AgentState.STOPPING:
                        handle.state = AgentState.STOPPING
                    self._transition(handle, AgentState.STOPPED)
                except LifecycleError:
                    handle.state = AgentState.STOPPED
            self.heartbeats.forget(handle.agent.name)
            self.events.unsubscribe_subscriber(handle.agent.name)
            handle.task = None
            handle.cycle_started_at = None
        self._running = False
        self._heartbeat_task = None
        self._monitor_task = None
        if self._lock is not None:
            self._lock.release()
            self._lock = None
        await self.events.publish(Event(topic="runtime.stopped", payload={}))
        self.logger.info("orchestrator stopped")

    async def _run_agent(self, handle: AgentHandle) -> None:
        agent = handle.agent
        ctx = self._context(handle)
        try:
            self._transition(handle, AgentState.STARTING)
            await agent.setup(ctx)
            for pattern in agent.subscriptions:
                self.events.subscribe(pattern, self._make_event_handler(handle), subscriber=agent.name)
            self._transition(handle, AgentState.RUNNING)
            handle.started_at = monotonic()
            self.heartbeats.beat(agent.name)
            await self.events.publish(Event(topic="agent.started", payload={"agent": agent.name}, source=agent.name))
            terminal = {AgentState.FAILED, AgentState.STOPPING, AgentState.STOPPED}
            while not self._stop.is_set() and handle.state not in terminal:
                self.heartbeats.beat(agent.name)
                await handle.pause_gate.wait()
                if self._stop.is_set() or handle.state in {AgentState.STOPPING, AgentState.FAILED}:
                    break
                if handle.state is AgentState.PAUSED:
                    self.heartbeats.beat(agent.name)
                    await asyncio.sleep(0.01)
                    continue
                try:
                    ready = self._dependencies_ready(handle)
                except DependencyError as error:
                    handle.last_error = str(error)
                    await self._fail_agent(handle, error, recoverable=False)
                    break
                if not ready:
                    await asyncio.sleep(0.02)
                    continue
                self.heartbeats.beat(agent.name)
                await self._run_cycle(handle)
                if handle.state.value == AgentState.FAILED.value:
                    break
                await self._sleep_with_heartbeat(handle, self._interval(agent))
        except asyncio.CancelledError:
            handle.last_error = "cancelled"
            raise
        except Exception as error:
            handle.last_error = type(error).__name__
            await self._fail_agent(handle, error, recoverable=False)
        finally:
            try:
                await agent.teardown(self._context(handle))
            except Exception as error:
                self.logger.error("agent teardown failed", agent=agent.name, error_type=type(error).__name__)
            self.events.unsubscribe_subscriber(agent.name)
            if handle.state not in {AgentState.STOPPED, AgentState.FAILED}:
                if handle.state is not AgentState.STOPPING:
                    try:
                        self._transition(handle, AgentState.STOPPING)
                    except LifecycleError:
                        handle.state = AgentState.STOPPING
                try:
                    self._transition(handle, AgentState.STOPPED)
                except LifecycleError:
                    handle.state = AgentState.STOPPED

    def _make_event_handler(self, handle: AgentHandle) -> Callable[[Event], Awaitable[None]]:
        async def _handler(event: Event) -> None:
            if handle.state not in {AgentState.RUNNING, AgentState.PAUSED}:
                return
            self.metrics.agent(handle.agent.name).events_received += 1
            await handle.agent.on_event(event, self._context(handle))

        return _handler

    async def _run_cycle(self, handle: AgentHandle) -> None:
        agent_name = handle.agent.name
        if handle.cycle_lock.locked() and self.config.overlap_policy == "skip":
            self.metrics.agent(agent_name).cycles_skipped += 1
            self.logger.warning("cycle skipped because previous execution is still running", agent=agent_name)
            return
        async with handle.cycle_lock:
            if not self._task_guard.acquire(f"cycle:{agent_name}"):
                self.metrics.agent(agent_name).cycles_skipped += 1
                return
            started = monotonic()
            handle.cycle_started_at = started
            pulse = asyncio.create_task(self._pulse_during_cycle(handle), name=f"pulse:{agent_name}")
            metrics = self.metrics.agent(agent_name)
            metrics.cycles_started += 1
            handle.cycle += 1
            ctx = self._context(handle)
            try:
                if self.config.cycle_timeout_seconds is None:
                    result = await handle.agent.run_once(ctx)
                else:
                    result = await asyncio.wait_for(
                        handle.agent.run_once(ctx),
                        timeout=self.config.cycle_timeout_seconds,
                    )
                handle.last_result = result
                handle.consecutive_failures = 0
                metrics.cycles_succeeded += 1
                self.heartbeats.beat(agent_name)
                await self.events.publish(
                    Event(
                        topic="agent.cycle.succeeded",
                        payload={"agent": agent_name, "cycle": handle.cycle},
                        source=agent_name,
                    )
                )
            except Exception as error:
                metrics.cycles_failed += 1
                handle.consecutive_failures += 1
                handle.last_error = type(error).__name__
                self.logger.error(
                    "agent cycle failed",
                    agent=agent_name,
                    cycle=handle.cycle,
                    error_type=type(error).__name__,
                )
                await self.events.publish(
                    Event(
                        topic="agent.cycle.failed",
                        payload={"agent": agent_name, "cycle": handle.cycle, "error_type": type(error).__name__},
                        source=agent_name,
                    )
                )
                await self._notify(
                    Incident(
                        title="Agent cycle failed",
                        severity="error",
                        agent=agent_name,
                        details={"error_type": type(error).__name__, "cycle": handle.cycle},
                    )
                )
                await self._recover_or_fail(handle, error)
            finally:
                pulse.cancel()
                await asyncio.gather(pulse, return_exceptions=True)
                metrics.duration.observe(monotonic() - started)
                handle.cycle_started_at = None
                handle.stall_reported = False
                self._task_guard.release(f"cycle:{agent_name}")

    async def _recover_or_fail(self, handle: AgentHandle, error: BaseException) -> None:
        decision = decide_recovery(
            recover_enabled=self.config.recover_failed_agents,
            agent_recover=handle.agent.recover,
            restarts=handle.restarts,
            max_restarts=self.config.max_restarts,
            policy=self.config.restart_retry,
            isolate_failures=self.config.isolate_failures,
        )
        if decision.should_restart:
            handle.restarts += 1
            self.metrics.agent(handle.agent.name).restarts += 1
            if handle.state is AgentState.RUNNING:
                self._transition(handle, AgentState.RECOVERING)
            self.logger.warning(
                "agent recovery scheduled",
                agent=handle.agent.name,
                delay_seconds=round(decision.delay_seconds, 3),
                restarts=handle.restarts,
            )
            await self._notify(
                Incident(
                    title="Agent recovery scheduled",
                    severity="warning",
                    agent=handle.agent.name,
                    details={"restarts": handle.restarts, "reason": decision.reason},
                )
            )
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=decision.delay_seconds)
            except TimeoutError:
                pass
            if not self._stop.is_set() and handle.state is AgentState.RECOVERING:
                self._transition(handle, AgentState.RUNNING)
            return
        await self._fail_agent(handle, error, recoverable=False)

    async def _fail_agent(self, handle: AgentHandle, error: BaseException, *, recoverable: bool) -> None:
        if handle.state is not AgentState.FAILED:
            try:
                if handle.state is AgentState.STARTING:
                    self._transition(handle, AgentState.FAILED)
                elif handle.state in {AgentState.RUNNING, AgentState.PAUSED, AgentState.RECOVERING}:
                    self._transition(handle, AgentState.FAILED)
                else:
                    handle.state = AgentState.FAILED
            except LifecycleError:
                handle.state = AgentState.FAILED
        handle.last_error = type(error).__name__ if not isinstance(error, DependencyError) else str(error)
        self.logger.error("agent isolated after failure", agent=handle.agent.name, error_type=type(error).__name__)
        await self._notify(
            Incident(
                title="Agent failed",
                severity="critical",
                agent=handle.agent.name,
                details={"error_type": type(error).__name__, "recoverable": recoverable},
            )
        )
        await self.events.publish(
            Event(topic="agent.failed", payload={"agent": handle.agent.name}, source=handle.agent.name)
        )
        if not self.config.isolate_failures:
            self.logger.error("failure isolation disabled; stopping runtime", agent=handle.agent.name)
            self._stop.set()
            if self._shutdown_task is None or self._shutdown_task.done():
                self._shutdown_task = asyncio.create_task(self.stop(), name="runtime-stop")

    async def _notify(self, incident: Incident) -> None:
        try:
            await self.notifier.send(incident)
        except Exception as error:
            self.metrics.increment("notification_failures")
            self.logger.error("notifier failed", error_type=type(error).__name__, title=incident.title)

    async def _sleep_with_heartbeat(self, handle: AgentHandle, seconds: float) -> None:
        deadline = monotonic() + seconds
        while not self._stop.is_set() and handle.state not in {AgentState.FAILED, AgentState.STOPPING}:
            remaining = deadline - monotonic()
            if remaining <= 0:
                return
            self.heartbeats.beat(handle.agent.name)
            slice_for = min(self.config.heartbeat_interval_seconds, remaining)
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=slice_for)
                return
            except TimeoutError:
                continue

    async def _pulse_during_cycle(self, handle: AgentHandle) -> None:
        try:
            while True:
                self.heartbeats.beat(handle.agent.name)
                await asyncio.sleep(self.config.heartbeat_interval_seconds)
        except asyncio.CancelledError:
            return

    async def _heartbeat_loop(self) -> None:
        """Watchdog loop. Agent tasks emit the actual pulses."""
        while not self._stop.is_set():
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=self.config.heartbeat_interval_seconds)
            except TimeoutError:
                pass

    def _is_stalled(self, handle: AgentHandle, *, now: float | None = None) -> bool:
        timeout = self.config.stall_timeout_seconds
        if timeout is None or handle.cycle_started_at is None:
            return False
        current = monotonic() if now is None else now
        return (current - handle.cycle_started_at) > timeout

    async def _health_loop(self) -> None:
        while not self._stop.is_set():
            stale = set(self.heartbeats.stale_agents())
            now = monotonic()
            for handle in self._agents.values():
                task_died = handle.task is not None and handle.task.done() and handle.state is AgentState.RUNNING
                heartbeat_stale = handle.agent.name in stale and handle.state is AgentState.RUNNING
                if heartbeat_stale or task_died:
                    if not handle.stale_reported:
                        title = "Agent task exited" if task_died and not heartbeat_stale else "Stale heartbeat"
                        self.logger.warning(title.lower(), agent=handle.agent.name)
                        if heartbeat_stale:
                            self.metrics.increment("stale_heartbeats")
                        await self._notify(
                            Incident(
                                title=title,
                                severity="warning",
                                agent=handle.agent.name,
                                details={"timeout_seconds": self.config.heartbeat_timeout_seconds},
                            )
                        )
                        handle.stale_reported = True
                    if task_died:
                        await self._fail_agent(handle, RuntimeError("agent task exited"), recoverable=False)
                elif handle.state is AgentState.RUNNING:
                    handle.stale_reported = False
                if self._is_stalled(handle, now=now) and handle.state is AgentState.RUNNING:
                    if not handle.stall_reported:
                        self.logger.warning("stalled agent detected", agent=handle.agent.name)
                        self.metrics.increment("stalled_agents")
                        await self._notify(
                            Incident(
                                title="Stalled agent",
                                severity="warning",
                                agent=handle.agent.name,
                                details={"timeout_seconds": self.config.stall_timeout_seconds},
                            )
                        )
                        handle.stall_reported = True
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=self.config.health_check_interval_seconds)
            except TimeoutError:
                pass

    def health(self) -> dict[str, Any]:
        heartbeat_view = self.heartbeats.snapshot()
        agents = []
        for handle in self._agents.values():
            heartbeat = heartbeat_view.get(handle.agent.name)
            if heartbeat is None:
                stale = handle.state is AgentState.RUNNING and handle.started_at is not None
            else:
                stale = bool(heartbeat.get("stale"))
            stalled = self._is_stalled(handle)
            status = classify_agent(
                state=handle.state,
                stale=stale and handle.state is AgentState.RUNNING,
                consecutive_failures=handle.consecutive_failures,
                max_restarts=self.config.max_restarts,
                stalled=stalled,
            )
            agents.append(
                {
                    "name": handle.agent.name,
                    "state": handle.state.value,
                    "status": status,
                    "cycle": handle.cycle,
                    "restarts": handle.restarts,
                    "consecutive_failures": handle.consecutive_failures,
                    "last_error": handle.last_error,
                    "stale": stale and handle.state is AgentState.RUNNING,
                    "stalled": stalled,
                    "heartbeat": heartbeat,
                    "metrics": self.metrics.agent(handle.agent.name).snapshot(),
                }
            )
        summary = health_summary(agents)
        summary["events"] = self.events.snapshot()
        summary["metrics"] = self.metrics.snapshot()
        return summary
