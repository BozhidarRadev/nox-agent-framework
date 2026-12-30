"""Health summaries derived from lifecycle state, heartbeats, and metrics."""

from __future__ import annotations

from typing import Any

from nox_agent.agent import AgentState

LEVELS = {"healthy": 0, "unknown": 1, "degraded": 2, "unhealthy": 3}


def worst_status(*statuses: str) -> str:
    if not statuses:
        return "unknown"
    return max(statuses, key=lambda item: LEVELS.get(item, 1))


def classify_agent(
    *,
    state: AgentState,
    stale: bool,
    consecutive_failures: int,
    max_restarts: int,
    stalled: bool = False,
) -> str:
    if state is AgentState.FAILED:
        return "unhealthy"
    if state in {AgentState.STOPPED, AgentState.CREATED}:
        return "unknown"
    if (stale or stalled) and state in {
        AgentState.RUNNING,
        AgentState.PAUSED,
        AgentState.RECOVERING,
        AgentState.STARTING,
    }:
        return "unhealthy"
    if consecutive_failures > max_restarts:
        return "unhealthy"
    if state is AgentState.RECOVERING or consecutive_failures > 0:
        return "degraded"
    if state is AgentState.PAUSED:
        return "degraded"
    if state is AgentState.RUNNING:
        return "healthy"
    return "unknown"


def health_summary(agents: list[dict[str, Any]]) -> dict[str, Any]:
    statuses = [item.get("status", "unknown") for item in agents]
    overall = worst_status(*statuses) if statuses else "unknown"
    counts = {level: statuses.count(level) for level in LEVELS}
    return {
        "status": overall,
        "counts": counts,
        "agents": agents,
    }
