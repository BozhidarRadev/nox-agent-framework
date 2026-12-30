"""Research agent example: summarize local notes and publish findings."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path

try:
    from examples._bootstrap import ROOT  # noqa: F401
except ModuleNotFoundError:
    import _bootstrap  # noqa: F401
from examples._paths import NOTES, OUTPUT
from nox_agent import Agent, AgentContext, Orchestrator, RuntimeConfig


class ResearchAgent(Agent):
    name = "research"
    interval_seconds = 0.2

    def __init__(self, notes_dir: Path = NOTES) -> None:
        super().__init__()
        self.notes_dir = notes_dir
        self.findings: list[dict[str, object]] = []

    async def run_once(self, ctx: AgentContext) -> dict[str, object]:
        documents = []
        for path in sorted(self.notes_dir.glob("*.txt")):
            text = path.read_text(encoding="utf-8")
            documents.append(
                {
                    "document": path.name,
                    "words": len(text.split()),
                    "mentions_retry": "retry" in text.lower(),
                }
            )
        finding = {"documents": documents, "count": len(documents)}
        self.findings.append(finding)
        await ctx.publish("research.completed", finding)
        ctx.logger.info("research cycle complete", documents=len(documents))
        return finding


async def main() -> None:
    OUTPUT.mkdir(parents=True, exist_ok=True)
    agent = ResearchAgent()
    orchestrator = Orchestrator(RuntimeConfig(log_json=False, heartbeat_timeout_seconds=4.0))
    orchestrator.register(agent)
    await orchestrator.run(duration_seconds=0.7)
    report = OUTPUT / "research.json"
    report.write_text(json.dumps(agent.findings[-1] if agent.findings else {}, indent=2), encoding="utf-8")
    print(f"research cycles={len(agent.findings)} output=examples/output/research.json")


if __name__ == "__main__":
    asyncio.run(main())
