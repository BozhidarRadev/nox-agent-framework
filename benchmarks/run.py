"""Reproducible synthetic-agent benchmarks. Uses only the standard library."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import platform
import statistics
import sys
import time
import tracemalloc
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from nox_agent import Agent, AgentContext, Event, EventBus, Orchestrator, RuntimeConfig  # noqa: E402


class BenchAgent(Agent):
    interval_seconds = 0.01

    def __init__(self, name: str) -> None:
        self.name = name
        super().__init__()
        self.cycles = 0
        self.started = asyncio.Event()

    async def setup(self, ctx: AgentContext) -> None:
        self.started.set()

    async def run_once(self, ctx: AgentContext) -> int:
        self.cycles += 1
        await ctx.publish(f"{self.name}.tick", {"cycle": self.cycles})
        return self.cycles


def _cpu_seconds() -> float | None:
    try:
        import resource
    except ImportError:
        return time.process_time()
    usage = resource.getrusage(resource.RUSAGE_SELF)
    return float(usage.ru_utime + usage.ru_stime)


async def _startup(agent_count: int) -> float:
    orchestrator = Orchestrator(RuntimeConfig(log_json=False, heartbeat_timeout_seconds=4.0, log_level="ERROR"))
    agents = [BenchAgent(f"agent-{index}") for index in range(agent_count)]
    for agent in agents:
        orchestrator.register(agent)
    started = time.perf_counter()
    await orchestrator.start()
    await asyncio.wait_for(asyncio.gather(*(agent.started.wait() for agent in agents)), timeout=2.0)
    elapsed = time.perf_counter() - started
    await orchestrator.stop()
    return elapsed


async def _throughput(agent_count: int, duration: float) -> dict[str, float]:
    orchestrator = Orchestrator(RuntimeConfig(log_json=False, heartbeat_timeout_seconds=4.0, log_level="ERROR"))
    agents = [BenchAgent(f"agent-{index}") for index in range(agent_count)]
    for agent in agents:
        orchestrator.register(agent)
    await orchestrator.start()
    await asyncio.sleep(duration)
    cycles = sum(agent.cycles for agent in agents)
    events = orchestrator.events.published
    await orchestrator.stop()
    return {
        "cycles": float(cycles),
        "cycle_throughput_per_second": cycles / duration,
        "events": float(events),
        "event_throughput_per_second": events / duration,
    }


async def _event_latency(samples: int = 200) -> dict[str, float]:
    bus = EventBus()
    latencies: list[float] = []

    async def handler(event: Event) -> None:
        return None

    bus.subscribe("bench", handler)
    for _ in range(samples):
        started = time.perf_counter()
        await bus.publish(Event(topic="bench"))
        latencies.append(time.perf_counter() - started)
    ordered = sorted(latencies)
    p95_index = min(len(ordered) - 1, int(len(ordered) * 0.95))
    return {
        "event_latency_mean_ms": statistics.mean(latencies) * 1000,
        "event_latency_p95_ms": ordered[p95_index] * 1000,
    }


async def _recovery_and_shutdown(agent_count: int) -> dict[str, float]:
    class Flaky(Agent):
        interval_seconds = 0.01

        def __init__(self) -> None:
            self.name = "flaky"
            super().__init__()
            self.calls = 0
            self.recovered = asyncio.Event()

        async def run_once(self, ctx: AgentContext) -> str:
            self.calls += 1
            if self.calls == 1:
                raise RuntimeError("synthetic")
            self.recovered.set()
            return "ok"

    from nox_agent.config import RetryPolicy

    orchestrator = Orchestrator(
        RuntimeConfig(
            log_json=False,
            log_level="ERROR",
            heartbeat_timeout_seconds=4.0,
            restart_retry=RetryPolicy(max_attempts=2, base_delay_seconds=0.01, max_delay_seconds=0.02, jitter_ratio=0),
        )
    )
    flaky = Flaky()
    orchestrator.register(flaky)
    for index in range(max(0, agent_count - 1)):
        orchestrator.register(BenchAgent(f"peer-{index}"))
    started = time.perf_counter()
    await orchestrator.start()
    try:
        await asyncio.wait_for(flaky.recovered.wait(), timeout=2.0)
    except TimeoutError:
        pass
    recovery = time.perf_counter() - started
    stop_started = time.perf_counter()
    await orchestrator.stop()
    shutdown = time.perf_counter() - stop_started
    return {"failure_recovery_seconds": recovery, "shutdown_seconds": shutdown}


async def run_suite(agent_counts: list[int], duration: float) -> dict[str, Any]:
    results: dict[str, Any] = {
        "python": sys.version.split()[0],
        "platform": platform.platform(),
        "pid": os.getpid(),
        "duration_seconds": duration,
        "configurations": {},
    }
    for count in agent_counts:
        tracemalloc.start()
        cpu_before = _cpu_seconds()
        wall_before = time.perf_counter()
        startup = await _startup(count)
        throughput = await _throughput(count, duration)
        recovery = await _recovery_and_shutdown(count)
        latency = await _event_latency()
        current, peak = tracemalloc.get_traced_memory()
        tracemalloc.stop()
        cpu_after = _cpu_seconds()
        wall = time.perf_counter() - wall_before
        cpu = None if cpu_before is None or cpu_after is None else cpu_after - cpu_before
        results["configurations"][str(count)] = {
            "startup_seconds": round(startup, 6),
            **{key: round(value, 6) for key, value in throughput.items()},
            **{key: round(value, 6) for key, value in recovery.items()},
            **{key: round(value, 6) for key, value in latency.items()},
            "cpu_seconds": None if cpu is None else round(cpu, 6),
            "wall_seconds": round(wall, 6),
            "memory_current_bytes": current,
            "memory_peak_bytes": peak,
        }
    return results


def main() -> None:
    parser = argparse.ArgumentParser(description="Run NOX Agent Framework synthetic benchmarks")
    parser.add_argument("--agents", default="1,10,50,100")
    parser.add_argument("--duration", type=float, default=0.5)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    counts = [int(item) for item in args.agents.split(",") if item]
    payload = asyncio.run(run_suite(counts, args.duration))
    rendered = json.dumps(payload, indent=2)
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(rendered + "\n", encoding="utf-8")
    print(rendered)


if __name__ == "__main__":
    main()
