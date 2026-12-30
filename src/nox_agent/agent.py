"""Standard agent interface and lifecycle state tracking."""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any

from nox_agent.errors import ConfigurationError, LifecycleError
from nox_agent.events import Event, EventBus
from nox_agent.logging import StructuredLogger
from nox_agent.metrics import AgentMetrics


class AgentState(StrEnum):
    CREATED = "created"
    STARTING = "starting"
    RUNNING = "running"
    PAUSED = "paused"
    STOPPING = "stopping"
    STOPPED = "stopped"
    FAILED = "failed"
    RECOVERING = "recovering"


ALLOWED_TRANSITIONS: dict[AgentState, frozenset[AgentState]] = {
    AgentState.CREATED: frozenset({AgentState.STARTING, AgentState.STOPPED}),
    AgentState.STARTING: frozenset({AgentState.RUNNING, AgentState.FAILED, AgentState.STOPPING}),
    AgentState.RUNNING: frozenset({AgentState.PAUSED, AgentState.STOPPING, AgentState.FAILED, AgentState.RECOVERING}),
    AgentState.PAUSED: frozenset({AgentState.RUNNING, AgentState.STOPPING, AgentState.FAILED}),
    AgentState.RECOVERING: frozenset({AgentState.RUNNING, AgentState.FAILED, AgentState.STOPPING}),
    AgentState.FAILED: frozenset({AgentState.RECOVERING, AgentState.STOPPING, AgentState.STOPPED}),
    AgentState.STOPPING: frozenset({AgentState.STOPPED, AgentState.FAILED}),
    AgentState.STOPPED: frozenset({AgentState.STARTING}),
}


def validate_transition(current: AgentState, target: AgentState) -> None:
    allowed = ALLOWED_TRANSITIONS.get(current, frozenset())
    if target not in allowed:
        raise LifecycleError(f"Cannot transition agent from {current.value} to {target.value}")


@dataclass
class AgentContext:
    """Per-cycle context passed to agent hooks."""

    agent_name: str
    cycle: int
    events: EventBus
    metrics: AgentMetrics
    logger: StructuredLogger
    extras: dict[str, Any] = field(default_factory=dict)

    async def publish(self, topic: str, payload: dict[str, Any] | None = None) -> None:
        await self.events.publish(Event(topic=topic, payload=payload or {}, source=self.agent_name))


class Agent(ABC):
    """Base class for framework agents.

    Subclasses must set ``name`` and implement ``run_once``. Optional hooks
    cover setup, teardown, inbound events, and routed tasks.
    """

    name: str = ""
    interval_seconds: float | None = None
    depends_on: tuple[str, ...] = ()
    recover: bool = True
    subscriptions: tuple[str, ...] = ()

    def __init__(self) -> None:
        if not getattr(self, "name", ""):
            raise ConfigurationError(f"{type(self).__name__} must define a non-empty name")
        if self.interval_seconds is not None and self.interval_seconds <= 0:
            raise ConfigurationError(f"Agent {self.name!r} interval_seconds must be > 0")
        if not isinstance(self.depends_on, tuple):
            raise ConfigurationError(f"Agent {self.name!r} depends_on must be a tuple of agent names")

    async def setup(self, ctx: AgentContext) -> None:
        """Allocate resources before the first cycle."""
        return None

    @abstractmethod
    async def run_once(self, ctx: AgentContext) -> Any:
        """Execute one unit of work."""

    async def teardown(self, ctx: AgentContext) -> None:
        """Release resources during shutdown."""
        return None

    async def on_event(self, event: Event, ctx: AgentContext) -> None:
        """Handle an event published on a subscribed topic."""
        return None

    async def handle_task(self, task: Task, ctx: AgentContext) -> Any:
        """Handle a task routed to this agent. Defaults to ``run_once``."""
        return await self.run_once(ctx)


@dataclass(frozen=True, slots=True)
class Task:
    """A unit of work routed to a named agent."""

    task_id: str
    agent: str
    payload: dict[str, Any] = field(default_factory=dict)
    depends_on: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if not self.task_id:
            raise ConfigurationError("task_id must be a non-empty string")
        if not self.agent:
            raise ConfigurationError("task agent must be a non-empty string")
        if not isinstance(self.payload, dict):
            raise ConfigurationError("task payload must be a dictionary")
