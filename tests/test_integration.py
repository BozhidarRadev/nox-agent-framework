import json
from pathlib import Path

import pytest
from examples.data_processing_agent import DataProcessingAgent
from examples.failing_agent_recovery import BrokenAgent, FlakyAgent
from examples.reporting_agent import ReportingAgent
from examples.research_agent import ResearchAgent
from tests.test_lifecycle import _wait_until

from nox_agent.agent import AgentState
from nox_agent.config import RetryPolicy, RuntimeConfig
from nox_agent.orchestrator import Orchestrator


@pytest.mark.asyncio
async def test_research_processing_reporting_workflow(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from examples import reporting_agent

    monkeypatch.setattr(reporting_agent, "OUTPUT", tmp_path)
    orchestrator = Orchestrator(RuntimeConfig(log_json=False, heartbeat_timeout_seconds=3, shutdown_timeout_seconds=2))
    research = ResearchAgent()
    processor = DataProcessingAgent()
    reporter = ReportingAgent()
    orchestrator.register(research)
    orchestrator.register(processor)
    orchestrator.register(reporter)
    await orchestrator.start()
    await _wait_until(lambda: reporter.reports_written >= 1, seconds=3)
    await orchestrator.stop()
    report = json.loads((tmp_path / "report.json").read_text(encoding="utf-8"))
    assert report["summary"]["records"] == 4
    assert research.findings
    assert processor.summary is not None


@pytest.mark.asyncio
async def test_failing_agent_recovers_while_peer_continues() -> None:
    orchestrator = Orchestrator(
        RuntimeConfig(
            log_json=False,
            max_restarts=3,
            heartbeat_timeout_seconds=3,
            restart_retry=RetryPolicy(max_attempts=3, base_delay_seconds=0.01, max_delay_seconds=0.02, jitter_ratio=0),
        )
    )
    flaky = FlakyAgent(fail_times=2)
    research = ResearchAgent()
    broken = BrokenAgent()
    orchestrator.register(research)
    orchestrator.register(flaky)
    orchestrator.register(broken)
    await orchestrator.start()
    await _wait_until(lambda: flaky.attempts >= 3, seconds=3)
    await _wait_until(lambda: orchestrator.get_state("broken") is AgentState.FAILED, seconds=4)
    assert research.findings
    assert orchestrator.get_state("flaky") is AgentState.RUNNING
    await orchestrator.stop()
