"""In-process event bus with topic routing, bounded delivery, and isolated handler failures."""

from __future__ import annotations

import asyncio
import fnmatch
from collections import defaultdict
from collections.abc import Awaitable, Callable
from contextvars import ContextVar
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any
from uuid import uuid4

from nox_agent.errors import ConfigurationError
from nox_agent.logging import StructuredLogger, get_logger

EventHandler = Callable[["Event"], Awaitable[None] | None]

_ACTIVE_BUSES: ContextVar[frozenset[int]] = ContextVar("nox_active_event_buses", default=frozenset())


@dataclass(frozen=True, slots=True)
class Event:
    topic: str
    payload: dict[str, Any] = field(default_factory=dict)
    source: str = "runtime"
    event_id: str = field(default_factory=lambda: uuid4().hex)
    created_at: str = field(default_factory=lambda: datetime.now(UTC).isoformat())

    def __post_init__(self) -> None:
        if not self.topic or not isinstance(self.topic, str):
            raise ConfigurationError("Event topic must be a non-empty string")
        if not isinstance(self.payload, dict):
            raise ConfigurationError("Event payload must be a dictionary")


@dataclass
class _Subscription:
    pattern: str
    handler: EventHandler
    subscriber: str


class EventBus:
    """Fan-out event bus. Handler exceptions are logged and do not stop delivery.

    ``queue_size`` bounds concurrent publish operations. Extra publishers wait
    for a free slot, which applies backpressure instead of growing without limit.
    Nested publishes from a handler on the same bus reuse the outer slot so a
    handler can emit follow-up events without deadlocking.
    """

    def __init__(
        self,
        *,
        queue_size: int = 256,
        logger: StructuredLogger | None = None,
        handler_timeout_seconds: float | None = None,
    ) -> None:
        if queue_size < 1:
            raise ConfigurationError("queue_size must be >= 1")
        if handler_timeout_seconds is not None and handler_timeout_seconds <= 0:
            raise ConfigurationError("handler_timeout_seconds must be > 0")
        self._queue_size = queue_size
        self._handler_timeout_seconds = handler_timeout_seconds
        self._subscriptions: list[_Subscription] = []
        self._logger = logger or get_logger("events")
        self._published = 0
        self._delivered = 0
        self._handler_failures = 0
        self._dropped = 0
        self._in_flight = 0
        self._waiting = 0
        self._slots = asyncio.Semaphore(queue_size)
        self._lock = asyncio.Lock()
        self._history: dict[str, list[Event]] = defaultdict(list)
        self._history_limit = 50
        self._topic_limit = 256

    @property
    def published(self) -> int:
        return self._published

    @property
    def handler_failures(self) -> int:
        return self._handler_failures

    def subscribe(self, pattern: str, handler: EventHandler, *, subscriber: str = "anonymous") -> None:
        if not pattern:
            raise ConfigurationError("Subscription pattern must be a non-empty string")
        self._subscriptions.append(_Subscription(pattern=pattern, handler=handler, subscriber=subscriber))

    def unsubscribe(self, handler: EventHandler) -> None:
        self._subscriptions = [item for item in self._subscriptions if item.handler is not handler]

    def unsubscribe_subscriber(self, subscriber: str) -> int:
        before = len(self._subscriptions)
        self._subscriptions = [item for item in self._subscriptions if item.subscriber != subscriber]
        return before - len(self._subscriptions)

    def recent(self, topic: str | None = None) -> list[Event]:
        if topic is None:
            events: list[Event] = []
            for items in self._history.values():
                events.extend(items)
            return sorted(events, key=lambda event: event.created_at)
        return list(self._history.get(topic, []))

    def _matches(self, pattern: str, topic: str) -> bool:
        return pattern == topic or fnmatch.fnmatch(topic, pattern)

    def _remember(self, event: Event) -> None:
        history = self._history[event.topic]
        history.append(event)
        if len(history) > self._history_limit:
            del history[0 : len(history) - self._history_limit]
        if len(self._history) > self._topic_limit:
            for topic in list(self._history):
                if topic != event.topic:
                    del self._history[topic]
                    break

    async def _invoke(self, subscription: _Subscription, event: Event) -> None:
        result = subscription.handler(event)
        if not asyncio.iscoroutine(result):
            return
        if self._handler_timeout_seconds is None:
            await result
            return
        await asyncio.wait_for(result, timeout=self._handler_timeout_seconds)

    async def publish(self, event: Event) -> int:
        active = _ACTIVE_BUSES.get()
        nested = id(self) in active
        acquired = False
        if not nested:
            self._waiting += 1
            try:
                await self._slots.acquire()
            finally:
                self._waiting -= 1
            acquired = True
            self._in_flight += 1
        token = _ACTIVE_BUSES.set(active | {id(self)})
        try:
            async with self._lock:
                self._published += 1
                self._remember(event)
                targets = [item for item in self._subscriptions if self._matches(item.pattern, event.topic)]

            delivered = 0
            for subscription in targets:
                try:
                    await self._invoke(subscription, event)
                    delivered += 1
                    self._delivered += 1
                except Exception as error:
                    self._handler_failures += 1
                    self._logger.error(
                        "event handler failed",
                        topic=event.topic,
                        subscriber=subscription.subscriber,
                        error_type=type(error).__name__,
                    )
            return delivered
        finally:
            _ACTIVE_BUSES.reset(token)
            if acquired:
                self._in_flight -= 1
                self._slots.release()

    def snapshot(self) -> dict[str, int]:
        return {
            "published": self._published,
            "delivered": self._delivered,
            "handler_failures": self._handler_failures,
            "dropped": self._dropped,
            "subscriptions": len(self._subscriptions),
            "queue_size": self._queue_size,
            "in_flight": self._in_flight,
            "waiting": self._waiting,
        }
