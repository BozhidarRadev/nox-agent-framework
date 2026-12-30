"""In-process runtime metrics for agents and the orchestrator."""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field
from threading import Lock
from time import monotonic
from typing import Any


@dataclass
class DurationStats:
    count: int = 0
    total_seconds: float = 0.0
    max_seconds: float = 0.0
    last_seconds: float = 0.0

    def observe(self, seconds: float) -> None:
        self.count += 1
        self.total_seconds += seconds
        self.last_seconds = seconds
        if seconds > self.max_seconds:
            self.max_seconds = seconds

    def snapshot(self) -> dict[str, float | int | None]:
        average = (self.total_seconds / self.count) if self.count else None
        return {
            "count": self.count,
            "total_seconds": round(self.total_seconds, 6),
            "max_seconds": round(self.max_seconds, 6),
            "last_seconds": round(self.last_seconds, 6),
            "average_seconds": None if average is None else round(average, 6),
        }


@dataclass
class AgentMetrics:
    cycles_started: int = 0
    cycles_succeeded: int = 0
    cycles_failed: int = 0
    cycles_skipped: int = 0
    restarts: int = 0
    events_received: int = 0
    tasks_completed: int = 0
    tasks_failed: int = 0
    duration: DurationStats = field(default_factory=DurationStats)

    def snapshot(self) -> dict[str, Any]:
        return {
            "cycles_started": self.cycles_started,
            "cycles_succeeded": self.cycles_succeeded,
            "cycles_failed": self.cycles_failed,
            "cycles_skipped": self.cycles_skipped,
            "restarts": self.restarts,
            "events_received": self.events_received,
            "tasks_completed": self.tasks_completed,
            "tasks_failed": self.tasks_failed,
            "duration": self.duration.snapshot(),
        }


class MetricsRegistry:
    """Thread-safe metrics store used by the runtime."""

    def __init__(self) -> None:
        self._lock = Lock()
        self._agents: dict[str, AgentMetrics] = defaultdict(AgentMetrics)
        self._counters: dict[str, int] = defaultdict(int)
        self.started_at = monotonic()

    def agent(self, name: str) -> AgentMetrics:
        with self._lock:
            return self._agents[name]

    def increment(self, name: str, amount: int = 1) -> None:
        with self._lock:
            self._counters[name] += amount

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return {
                "uptime_seconds": round(monotonic() - self.started_at, 3),
                "counters": dict(self._counters),
                "agents": {name: metrics.snapshot() for name, metrics in self._agents.items()},
            }
