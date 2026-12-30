"""Demonstrate bounded recovery and isolation of a permanently failing agent."""

from __future__ import annotations

import asyncio

try:
    from examples._bootstrap import ROOT  # noqa: F401
except ModuleNotFoundError:
    import _bootstrap  # noqa: F401
from examples.research_agent import ResearchAgent
from nox_agent import Agent, AgentContext, Orchestrator, RetryPolicy, RuntimeConfig
from nox_agent.agent import AgentState
from nox_agent.notifications import MemoryNotifier


class FlakyAgent(Agent):
    name = "flaky"
    interval_seconds = 0.1

    def __init__(self, fail_times: int = 2) -> None:
        super().__init__()
        self.fail_times = fail_times
        self.attempts = 0

    async def run_once(self, ctx: AgentContext) -> str:
        self.attempts += 1
        if self.attempts <= self.fail_times:
            raise RuntimeError("synthetic transient failure")
        return "recovered"


class BrokenAgent(Agent):
    name = "broken"
    interval_seconds = 0.1
    recover = True

    async def run_once(self, ctx: AgentContext) -> None:
        raise RuntimeError("synthetic permanent failure")


async def main() -> None:
    notifier = MemoryNotifier()
    config = RuntimeConfig(
        log_json=False,
        max_restarts=2,
        heartbeat_timeout_seconds=4.0,
        restart_retry=RetryPolicy(
            max_attempts=2,
            base_delay_seconds=0.05,
            max_delay_seconds=0.1,
            jitter_ratio=0,
        ),
    )
    orchestrator = Orchestrator(config, notifier=notifier)
    research = ResearchAgent()
    flaky = FlakyAgent()
    broken = BrokenAgent()
    orchestrator.register(research)
    orchestrator.register(flaky)
    orchestrator.register(broken)
    await orchestrator.start()
    deadline = asyncio.get_running_loop().time() + 3.0
    while asyncio.get_running_loop().time() < deadline:
        if flaky.attempts >= 3 and orchestrator.get_state("broken") is AgentState.FAILED:
            break
        await asyncio.sleep(0.05)
    health = orchestrator.health()
    broken_state = orchestrator.get_state("broken").value
    await orchestrator.stop()
    print(
        f"flaky_attempts={flaky.attempts} research_cycles={len(research.findings)} "
        f"broken_state={broken_state} incidents={len(notifier.incidents)}"
    )
    print(f"overall_health={health['status']}")


if __name__ == "__main__":
    asyncio.run(main())
