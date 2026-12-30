"""Failure recovery decisions for isolated agents."""

from __future__ import annotations

from dataclasses import dataclass

from nox_agent.agent import AgentState
from nox_agent.config import RetryPolicy


@dataclass(frozen=True, slots=True)
class RecoveryDecision:
    should_restart: bool
    delay_seconds: float
    reason: str
    next_state: AgentState


def decide_recovery(
    *,
    recover_enabled: bool,
    agent_recover: bool,
    restarts: int,
    max_restarts: int,
    policy: RetryPolicy,
    isolate_failures: bool,
) -> RecoveryDecision:
    """Choose whether a failed cycle should restart the agent or isolate it."""
    if not recover_enabled or not agent_recover:
        return RecoveryDecision(
            should_restart=False,
            delay_seconds=0.0,
            reason="recovery_disabled",
            next_state=AgentState.FAILED if isolate_failures else AgentState.STOPPING,
        )
    if restarts >= max_restarts:
        return RecoveryDecision(
            should_restart=False,
            delay_seconds=0.0,
            reason="restart_budget_exhausted",
            next_state=AgentState.FAILED,
        )
    delay = policy.delay_for_attempt(restarts + 1)
    return RecoveryDecision(
        should_restart=True,
        delay_seconds=delay,
        reason="retry_scheduled",
        next_state=AgentState.RECOVERING,
    )
