"""Bounded stress and endurance checks for the synthetic runtime."""

from __future__ import annotations

import argparse
import asyncio
import gc
import json
import sys
import time
import tracemalloc
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from nox_agent import Agent, AgentContext, Event, EventBus, Orchestrator, RetryPolicy, RuntimeConfig  # noqa: E402
from nox_agent.agent import AgentState  # noqa: E402


class LightAgent(Agent):
    interval_seconds = 0.02

    def __init__(self, name: str) -> None:
        self.name = name
        super().__init__()
        self.cycles = 0

    async def run_once(self, ctx: AgentContext) -> int:
        self.cycles += 1
        await ctx.publish(f"{self.name}.tick", {"cycle": self.cycles})
        return self.cycles


class CrashingAgent(Agent):
    interval_seconds = 0.02
    recover = True

    def __init__(self, name: str) -> None:
        self.name = name
        super().__init__()
        self.calls = 0

    async def run_once(self, ctx: AgentContext) -> str:
        self.calls += 1
        if self.calls % 3 == 0:
            raise RuntimeError("synthetic crash")
        return "ok"


def _pending_tasks() -> list[str]:
    current = asyncio.current_task()
    names = []
    for task in asyncio.all_tasks():
        if task is current or task.done():
            continue
        names.append(task.get_name())
    return names


async def stress_once() -> dict[str, Any]:
    bus = EventBus(queue_size=4)
    nested = {"count": 0}

    async def handler(event: Event) -> None:
        nested["count"] += 1
        if event.topic == "outer":
            await bus.publish(Event(topic="inner"))

    bus.subscribe("*", handler)
    await bus.publish(Event(topic="outer"))

    hold = asyncio.Event()
    started = asyncio.Event()

    async def slow(event: Event) -> None:
        started.set()
        await hold.wait()

    sat = EventBus(queue_size=1)
    sat.subscribe("work", slow)
    first = asyncio.create_task(sat.publish(Event(topic="work")))
    await started.wait()
    waiting = asyncio.create_task(sat.publish(Event(topic="work")))
    await asyncio.sleep(0.01)
    waiting.cancel()
    try:
        await waiting
    except asyncio.CancelledError:
        pass
    hold.set()
    await first

    orch = Orchestrator(
        RuntimeConfig(
            log_json=False,
            log_level="ERROR",
            heartbeat_timeout_seconds=2.0,
            health_check_interval_seconds=0.05,
            shutdown_timeout_seconds=2.0,
            max_restarts=8,
            restart_retry=RetryPolicy(max_attempts=2, base_delay_seconds=0.01, max_delay_seconds=0.02, jitter_ratio=0),
        )
    )
    agents = [LightAgent(f"light-{index}") for index in range(100)]
    crasher = CrashingAgent("crasher")
    for agent in agents:
        orch.register(agent)
    orch.register(crasher)
    await orch.start()
    await asyncio.sleep(0.4)
    for name in ("light-0", "light-1", "light-2"):
        await orch.pause(name)
        await orch.resume(name)
    health = orch.health()
    await orch.stop()
    leftover = _pending_tasks()
    return {
        "nested_deliveries": nested["count"],
        "queue_in_flight": sat.snapshot()["in_flight"],
        "health_status": health["status"],
        "crasher_calls": crasher.calls,
        "light_cycles": sum(agent.cycles for agent in agents),
        "leftover_tasks": leftover,
        "subscriptions_after_stop": orch.events.snapshot()["subscriptions"],
        "running_after_stop": orch.running,
        "states_stopped": all(orch.get_state(agent.name) is AgentState.STOPPED for agent in agents),
    }


async def endurance(seconds: float) -> dict[str, Any]:
    tracemalloc.start()
    gc.collect()
    baseline_current, baseline_peak = tracemalloc.get_traced_memory()
    started = time.perf_counter()
    iterations = 0
    samples: list[dict[str, Any]] = []
    failures: list[str] = []
    max_pending = 0
    while time.perf_counter() - started < seconds:
        result = await stress_once()
        iterations += 1
        pending = result["leftover_tasks"]
        max_pending = max(max_pending, len(pending))
        if pending:
            failures.append(f"iteration {iterations} leftover tasks: {pending}")
        if result["queue_in_flight"] != 0:
            failures.append(f"iteration {iterations} queue slot leak")
        if result["subscriptions_after_stop"] != 0:
            failures.append(f"iteration {iterations} leftover subscriptions")
        if result["running_after_stop"] or not result["states_stopped"]:
            failures.append(f"iteration {iterations} unclean shutdown")
        if iterations == 1 or iterations % 10 == 0:
            gc.collect()
            current, peak = tracemalloc.get_traced_memory()
            samples.append(
                {
                    "iteration": iterations,
                    "elapsed_seconds": round(time.perf_counter() - started, 3),
                    "memory_current_bytes": current,
                    "memory_peak_bytes": peak,
                    "light_cycles": result["light_cycles"],
                    "crasher_calls": result["crasher_calls"],
                }
            )
    gc.collect()
    final_current, final_peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    growth = final_current - baseline_current
    return {
        "duration_seconds": round(time.perf_counter() - started, 3),
        "iterations": iterations,
        "failures": failures,
        "max_leftover_tasks": max_pending,
        "memory_baseline_bytes": baseline_current,
        "memory_final_bytes": final_current,
        "memory_peak_bytes": final_peak,
        "memory_growth_bytes": growth,
        "samples": samples,
        "ok": not failures and max_pending == 0,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Run NOX Agent Framework endurance checks")
    parser.add_argument("--seconds", type=float, default=900.0)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    payload = asyncio.run(endurance(args.seconds))
    rendered = json.dumps(payload, indent=2)
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(rendered + "\n", encoding="utf-8")
    print(rendered)
    if not payload["ok"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
