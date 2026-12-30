"""Interval scheduling, one-shot delays, and in-flight duplicate protection."""

from __future__ import annotations

import asyncio
from collections import OrderedDict
from dataclasses import dataclass, field
from time import monotonic
from typing import Any
from uuid import uuid4

from nox_agent.agent import Task
from nox_agent.errors import ConfigurationError, DuplicateExecutionError


class InFlightGuard:
    """Prevent the same identity from executing twice at the same time."""

    def __init__(self) -> None:
        self._active: set[str] = set()

    def acquire(self, key: str) -> bool:
        if key in self._active:
            return False
        self._active.add(key)
        return True

    def release(self, key: str) -> None:
        self._active.discard(key)

    def active(self) -> frozenset[str]:
        return frozenset(self._active)

    def require(self, key: str) -> None:
        if not self.acquire(key):
            raise DuplicateExecutionError(f"Work {key!r} is already running")


@dataclass(order=True)
class ScheduledItem:
    due_at: float
    sequence: int
    task: Task = field(compare=False)
    interval_seconds: float | None = field(default=None, compare=False)


class Scheduler:
    """Cooperative scheduler for interval and delayed tasks."""

    def __init__(self, *, completed_limit: int = 1024) -> None:
        if completed_limit < 1:
            raise ConfigurationError("completed_limit must be >= 1")
        self._items: list[ScheduledItem] = []
        self._sequence = 0
        self._guard = InFlightGuard()
        self._completed: OrderedDict[str, None] = OrderedDict()
        self._completed_limit = completed_limit

    @property
    def guard(self) -> InFlightGuard:
        return self._guard

    def schedule_interval(self, agent: str, interval_seconds: float, *, payload: dict[str, Any] | None = None) -> Task:
        if interval_seconds <= 0:
            raise ConfigurationError("interval_seconds must be > 0")
        task = Task(task_id=f"{agent}:interval", agent=agent, payload=payload or {})
        self._push(task, delay=0.0, interval=interval_seconds)
        return task

    def schedule_once(
        self,
        agent: str,
        *,
        delay_seconds: float = 0.0,
        payload: dict[str, Any] | None = None,
        task_id: str | None = None,
        depends_on: tuple[str, ...] = (),
    ) -> Task:
        if delay_seconds < 0:
            raise ConfigurationError("delay_seconds must be >= 0")
        task = Task(
            task_id=task_id or uuid4().hex,
            agent=agent,
            payload=payload or {},
            depends_on=depends_on,
        )
        if task.task_id in self._completed:
            raise DuplicateExecutionError(f"Task {task.task_id!r} already completed")
        self._push(task, delay=delay_seconds, interval=None)
        return task

    def _push(self, task: Task, *, delay: float, interval: float | None) -> None:
        self._sequence += 1
        item = ScheduledItem(
            due_at=monotonic() + delay,
            sequence=self._sequence,
            task=task,
            interval_seconds=interval,
        )
        self._items.append(item)
        self._items.sort()

    def due(self, *, now: float | None = None) -> list[ScheduledItem]:
        current = monotonic() if now is None else now
        ready = [item for item in self._items if item.due_at <= current]
        self._items = [item for item in self._items if item.due_at > current]
        return ready

    def complete(self, item: ScheduledItem) -> None:
        self._guard.release(item.task.task_id)
        if item.interval_seconds:
            self._push(item.task, delay=item.interval_seconds, interval=item.interval_seconds)
        else:
            self._remember_completed(item.task.task_id)

    def _remember_completed(self, task_id: str) -> None:
        self._completed[task_id] = None
        self._completed.move_to_end(task_id)
        while len(self._completed) > self._completed_limit:
            self._completed.popitem(last=False)

    def fail(self, item: ScheduledItem, *, retry_delay: float | None = None) -> None:
        self._guard.release(item.task.task_id)
        if item.interval_seconds:
            self._push(item.task, delay=item.interval_seconds, interval=item.interval_seconds)
        elif retry_delay is not None:
            self._push(item.task, delay=retry_delay, interval=None)

    def pending_count(self) -> int:
        return len(self._items)

    async def wait_for_due(self, stop: asyncio.Event, *, seconds: float = 0.1) -> None:
        try:
            await asyncio.wait_for(stop.wait(), timeout=seconds)
        except TimeoutError:
            return
