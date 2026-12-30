"""Multi-agent workflow: research -> process -> report, with a monitor."""

from __future__ import annotations

import asyncio
import json

try:
    from examples._bootstrap import ROOT  # noqa: F401
except ModuleNotFoundError:
    import _bootstrap  # noqa: F401
from examples._paths import OUTPUT
from examples.data_processing_agent import DataProcessingAgent
from examples.monitoring_agent import MonitoringAgent
from examples.reporting_agent import ReportingAgent
from examples.research_agent import ResearchAgent
from nox_agent import Orchestrator, RuntimeConfig
from nox_agent.notifications import MemoryNotifier


async def main() -> None:
    OUTPUT.mkdir(parents=True, exist_ok=True)
    notifier = MemoryNotifier()
    orchestrator = Orchestrator(
        RuntimeConfig(log_json=False, heartbeat_timeout_seconds=4.0),
        notifier=notifier,
    )
    research = ResearchAgent()
    processor = DataProcessingAgent()
    reporter = ReportingAgent()
    monitor = MonitoringAgent(orchestrator)
    orchestrator.register(research)
    orchestrator.register(processor)
    orchestrator.register(reporter)
    orchestrator.register(monitor)
    await orchestrator.start()
    await asyncio.sleep(1.2)
    health = orchestrator.health()["status"]
    await orchestrator.stop()
    summary = {
        "research_cycles": len(research.findings),
        "processor_summary": processor.summary,
        "reports_written": reporter.reports_written,
        "monitor_snapshots": len(monitor.snapshots),
        "health": health,
    }
    path = OUTPUT / "workflow.json"
    path.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    asyncio.run(main())
