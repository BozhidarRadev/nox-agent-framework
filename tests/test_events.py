import pytest

from nox_agent.events import Event, EventBus


@pytest.mark.asyncio
async def test_event_routing_and_wildcard() -> None:
    bus = EventBus()
    received: list[str] = []

    async def handler(event: Event) -> None:
        received.append(event.topic)

    bus.subscribe("research.*", handler, subscriber="worker")
    delivered = await bus.publish(Event(topic="research.completed", payload={"ok": True}))
    missed = await bus.publish(Event(topic="report.written", payload={}))
    assert delivered == 1
    assert missed == 0
    assert received == ["research.completed"]


@pytest.mark.asyncio
async def test_handler_failure_is_isolated() -> None:
    bus = EventBus()
    seen: list[str] = []

    async def bad(event: Event) -> None:
        raise RuntimeError("handler boom")

    async def good(event: Event) -> None:
        seen.append(event.topic)

    bus.subscribe("agent.*", bad, subscriber="bad")
    bus.subscribe("agent.*", good, subscriber="good")
    delivered = await bus.publish(Event(topic="agent.started", payload={}))
    assert delivered == 1
    assert seen == ["agent.started"]
    assert bus.handler_failures == 1
