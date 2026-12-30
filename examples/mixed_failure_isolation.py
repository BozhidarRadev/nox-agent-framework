"""Keep healthy agents running while another agent repeatedly fails."""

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


class SteadyAgent(Agent):
    name = "steady"
    interval_seconds = 0.1

    def __init__(self) -> None:
        super().__init__()
        self.cycles = 0

    async def run_once(self, ctx: AgentContext) -> int:
        self.cycles += 1
        return self.cycles


class RepeatingFailureAgent(Agent):
    name = "unstable"
    interval_seconds = 0.1
    recover = True

    def __init__(self) -> None:
        super().__init__()
        self.attempts = 0

    async def run_once(self, ctx: AgentContext) -> None:
        self.attempts += 1
        raise RuntimeError("synthetic repeating failure")


async def main() -> None:
    notifier = MemoryNotifier()
    orchestrator = Orchestrator(
        RuntimeConfig(
            log_json=False,
            max_restarts=2,
            heartbeat_timeout_seconds=4.0,
            stall_timeout_seconds=2.0,
            restart_retry=RetryPolicy(
                max_attempts=2,
                base_delay_seconds=0.05,
                max_delay_seconds=0.1,
                jitter_ratio=0,
            ),
        ),
        notifier=notifier,
    )
    research = ResearchAgent()
    steady = SteadyAgent()
    unstable = RepeatingFailureAgent()
    orchestrator.register(research)
    orchestrator.register(steady)
    orchestrator.register(unstable)
    await orchestrator.start()
    deadline = asyncio.get_running_loop().time() + 3.0
    while asyncio.get_running_loop().time() < deadline:
        if orchestrator.get_state("unstable") is AgentState.FAILED and steady.cycles >= 3:
            break
        await asyncio.sleep(0.05)
    health = orchestrator.health()
    unstable_state = orchestrator.get_state("unstable").value
    steady_cycles = steady.cycles
    research_cycles = len(research.findings)
    await orchestrator.stop()
    print(
        f"unstable_state={unstable_state} unstable_attempts={unstable.attempts} "
        f"steady_cycles={steady_cycles} research_cycles={research_cycles} "
        f"incidents={len(notifier.incidents)} health={health['status']}"
    )


if __name__ == "__main__":
    asyncio.run(main())
