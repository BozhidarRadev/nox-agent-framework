"""Data processing agent example: aggregate a local JSON fixture."""

from __future__ import annotations

import asyncio
import json
from collections import Counter
from pathlib import Path

try:
    from examples._bootstrap import ROOT  # noqa: F401
except ModuleNotFoundError:
    import _bootstrap  # noqa: F401
from examples._paths import OUTPUT, RECORDS
from nox_agent import Agent, AgentContext, Orchestrator, RuntimeConfig


class DataProcessingAgent(Agent):
    name = "processor"
    interval_seconds = 0.2

    def __init__(self, records_path: Path = RECORDS) -> None:
        super().__init__()
        self.records_path = records_path
        self.summary: dict[str, object] | None = None

    async def run_once(self, ctx: AgentContext) -> dict[str, object]:
        records = json.loads(self.records_path.read_text(encoding="utf-8"))
        totals: Counter[str] = Counter()
        values = 0
        for record in records:
            totals[str(record["category"])] += 1
            values += int(record["value"])
        self.summary = {
            "records": len(records),
            "categories": dict(totals),
            "value_sum": values,
        }
        await ctx.publish("processing.completed", self.summary)
        return self.summary


async def main() -> None:
    OUTPUT.mkdir(parents=True, exist_ok=True)
    agent = DataProcessingAgent()
    orchestrator = Orchestrator(RuntimeConfig(log_json=False, heartbeat_timeout_seconds=4.0))
    orchestrator.register(agent)
    await orchestrator.run(duration_seconds=0.6)
    path = OUTPUT / "processing.json"
    path.write_text(json.dumps(agent.summary, indent=2), encoding="utf-8")
    print(f"processed={agent.summary} output=examples/output/processing.json")


if __name__ == "__main__":
    asyncio.run(main())
