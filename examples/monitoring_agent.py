"""Monitoring agent example: print runtime health while another agent works."""

from __future__ import annotations

import asyncio

try:
    from examples._bootstrap import ROOT  # noqa: F401
except ModuleNotFoundError:
    import _bootstrap  # noqa: F401
from examples.research_agent import ResearchAgent
from nox_agent import Agent, AgentContext, Orchestrator, RuntimeConfig


class MonitoringAgent(Agent):
    name = "monitor"
    interval_seconds = 0.2
    depends_on = ("research",)

    def __init__(self, orchestrator: Orchestrator) -> None:
        super().__init__()
        self.orchestrator = orchestrator
        self.snapshots: list[dict[str, object]] = []

    async def run_once(self, ctx: AgentContext) -> dict[str, object]:
        snapshot = self.orchestrator.health()
        self.snapshots.append({"status": snapshot["status"], "agents": len(snapshot["agents"])})
        ctx.logger.info("health snapshot", status=snapshot["status"])
        return snapshot


async def main() -> None:
    orchestrator = Orchestrator(RuntimeConfig(log_json=False, heartbeat_timeout_seconds=4.0))
    research = ResearchAgent()
    monitor = MonitoringAgent(orchestrator)
    orchestrator.register(research)
    orchestrator.register(monitor)
    await orchestrator.run(duration_seconds=0.8)
    print(f"monitor snapshots={len(monitor.snapshots)} last={monitor.snapshots[-1] if monitor.snapshots else None}")


if __name__ == "__main__":
    asyncio.run(main())
