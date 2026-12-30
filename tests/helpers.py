from __future__ import annotations

from typing import Any

from nox_agent.agent import Agent, AgentContext
from nox_agent.events import Event


class RecordingAgent(Agent):
    def __init__(
        self,
        name: str,
        *,
        interval_seconds: float = 0.05,
        fail_times: int = 0,
        depends_on: tuple[str, ...] = (),
        subscriptions: tuple[str, ...] = (),
        recover: bool = True,
        hang_seconds: float = 0.0,
    ) -> None:
        self.name = name
        self.interval_seconds = interval_seconds
        self.depends_on = depends_on
        self.subscriptions = subscriptions
        self.recover = recover
        super().__init__()
        self.fail_times = fail_times
        self.hang_seconds = hang_seconds
        self.calls = 0
        self.setup_calls = 0
        self.teardown_calls = 0
        self.events: list[Event] = []
        self.results: list[Any] = []

    async def setup(self, ctx: AgentContext) -> None:
        self.setup_calls += 1

    async def teardown(self, ctx: AgentContext) -> None:
        self.teardown_calls += 1

    async def on_event(self, event: Event, ctx: AgentContext) -> None:
        self.events.append(event)

    async def run_once(self, ctx: AgentContext) -> Any:
        import asyncio

        self.calls += 1
        if self.hang_seconds:
            await asyncio.sleep(self.hang_seconds)
        if self.calls <= self.fail_times:
            raise RuntimeError(f"{self.name} synthetic failure {self.calls}")
        result = {"agent": self.name, "cycle": ctx.cycle, "calls": self.calls}
        self.results.append(result)
        await ctx.publish(f"{self.name}.done", result)
        return result
