"""Reporting agent example: write a local summary from processed records."""

from __future__ import annotations

import asyncio
import json

try:
    from examples._bootstrap import ROOT  # noqa: F401
except ModuleNotFoundError:
    import _bootstrap  # noqa: F401
from examples._paths import OUTPUT
from examples.data_processing_agent import DataProcessingAgent
from nox_agent import Agent, AgentContext, Orchestrator, RuntimeConfig
from nox_agent.events import Event


class ReportingAgent(Agent):
    name = "reporter"
    interval_seconds = 0.25
    depends_on = ("processor",)
    subscriptions = ("processing.completed",)

    def __init__(self) -> None:
        super().__init__()
        self.latest: dict[str, object] | None = None
        self.reports_written = 0

    async def on_event(self, event: Event, ctx: AgentContext) -> None:
        self.latest = dict(event.payload)

    async def run_once(self, ctx: AgentContext) -> dict[str, object] | None:
        if not self.latest:
            return None
        OUTPUT.mkdir(parents=True, exist_ok=True)
        path = OUTPUT / "report.json"
        payload = {"title": "Synthetic operations report", "summary": self.latest}
        path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
        self.reports_written += 1
        await ctx.publish("report.written", {"path": str(path.name), "count": self.reports_written})
        return payload


async def main() -> None:
    orchestrator = Orchestrator(RuntimeConfig(log_json=False, heartbeat_timeout_seconds=4.0))
    processor = DataProcessingAgent()
    reporter = ReportingAgent()
    orchestrator.register(processor)
    orchestrator.register(reporter)
    await orchestrator.run(duration_seconds=0.9)
    print(f"reports_written={reporter.reports_written} latest={reporter.latest}")


if __name__ == "__main__":
    asyncio.run(main())
