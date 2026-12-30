"""Repeated v0.1.0 vs v0.2.0 benchmark comparison using only the standard library."""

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


def _install_src(src: Path) -> None:
    resolved = str(src.resolve())
    sys.path = [resolved, *[item for item in sys.path if item != resolved]]


def _percentile(values: list[float], pct: float) -> float:
    if not values:
        raise ValueError("no values")
    ordered = sorted(values)
    index = min(len(ordered) - 1, max(0, int(round((pct / 100) * (len(ordered) - 1)))))
    return ordered[index]


def summarize(values: list[float]) -> dict[str, float]:
    mean = statistics.mean(values)
    stdev = statistics.stdev(values) if len(values) > 1 else 0.0
    return {
        "n": float(len(values)),
        "median": median(values),
        "p95": _percentile(values, 95),
        "min": min(values),
        "max": max(values),
        "mean": mean,
        "stdev": stdev,
        "cv": 0.0 if mean == 0 else stdev / mean,
    }


def median(values: list[float]) -> float:
    return float(statistics.median(values))


def _cpu_seconds() -> float:
    try:
        import resource
    except ImportError:
        return time.process_time()
    usage = resource.getrusage(resource.RUSAGE_SELF)
    return float(usage.ru_utime + usage.ru_stime)


async def _measure_once(agent_count: int, duration: float) -> dict[str, float]:
    from nox_agent import Agent, AgentContext, Event, EventBus, Orchestrator, RuntimeConfig
    from nox_agent.config import RetryPolicy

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

    tracemalloc.start()
    cpu_before = _cpu_seconds()

    startup_orch = Orchestrator(RuntimeConfig(log_json=False, heartbeat_timeout_seconds=4.0, log_level="ERROR"))
    startup_agents = [BenchAgent(f"start-{index}") for index in range(agent_count)]
    for agent in startup_agents:
        startup_orch.register(agent)
    startup_started = time.perf_counter()
    await startup_orch.start()
    await asyncio.wait_for(asyncio.gather(*(agent.started.wait() for agent in startup_agents)), timeout=5.0)
    startup = time.perf_counter() - startup_started
    await startup_orch.stop()

    throughput_orch = Orchestrator(RuntimeConfig(log_json=False, heartbeat_timeout_seconds=4.0, log_level="ERROR"))
    throughput_agents = [BenchAgent(f"agent-{index}") for index in range(agent_count)]
    for agent in throughput_agents:
        throughput_orch.register(agent)
    await throughput_orch.start()
    await asyncio.sleep(duration)
    cycles = sum(agent.cycles for agent in throughput_agents)
    events = throughput_orch.events.published
    await throughput_orch.stop()

    recovery_orch = Orchestrator(
        RuntimeConfig(
            log_json=False,
            log_level="ERROR",
            heartbeat_timeout_seconds=4.0,
            restart_retry=RetryPolicy(max_attempts=2, base_delay_seconds=0.01, max_delay_seconds=0.02, jitter_ratio=0),
        )
    )
    flaky = Flaky()
    recovery_orch.register(flaky)
    for index in range(max(0, agent_count - 1)):
        recovery_orch.register(BenchAgent(f"peer-{index}"))
    recovery_started = time.perf_counter()
    await recovery_orch.start()
    await asyncio.wait_for(flaky.recovered.wait(), timeout=5.0)
    recovery = time.perf_counter() - recovery_started
    stop_started = time.perf_counter()
    await recovery_orch.stop()
    shutdown = time.perf_counter() - stop_started

    bus = EventBus()
    latencies: list[float] = []

    async def handler(event: Event) -> None:
        return None

    bus.subscribe("bench", handler)
    for _ in range(200):
        started = time.perf_counter()
        await bus.publish(Event(topic="bench"))
        latencies.append((time.perf_counter() - started) * 1000)

    current, peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    cpu = _cpu_seconds() - cpu_before
    return {
        "startup_seconds": startup,
        "cycle_throughput_per_second": cycles / duration,
        "event_throughput_per_second": events / duration,
        "event_latency_median_ms": float(statistics.median(latencies)),
        "event_latency_p95_ms": _percentile(latencies, 95),
        "failure_recovery_seconds": recovery,
        "shutdown_seconds": shutdown,
        "cpu_seconds": cpu,
        "memory_peak_bytes": float(peak),
        "memory_current_bytes": float(current),
    }


async def run_repeated(
    *,
    agent_counts: list[int],
    duration: float,
    warmup: int,
    runs: int,
) -> dict[str, Any]:
    import nox_agent

    results: dict[str, Any] = {
        "version": getattr(nox_agent, "__version__", "unknown"),
        "python": sys.version.split()[0],
        "platform": platform.platform(),
        "pid": os.getpid(),
        "duration_seconds": duration,
        "warmup_runs": warmup,
        "measured_runs": runs,
        "configurations": {},
    }
    for count in agent_counts:
        for _ in range(warmup):
            await _measure_once(count, duration)
        samples: dict[str, list[float]] = {}
        raw: list[dict[str, float]] = []
        for _ in range(runs):
            measurement = await _measure_once(count, duration)
            raw.append(measurement)
            for key, value in measurement.items():
                samples.setdefault(key, []).append(value)
        results["configurations"][str(count)] = {
            "summary": {
                key: {stat: round(val, 6) for stat, val in summarize(vals).items()} for key, vals in samples.items()
            },
            "runs": [{key: round(val, 6) for key, val in item.items()} for item in raw],
        }
    return results


def main() -> None:
    parser = argparse.ArgumentParser(description="Repeated NOX Agent Framework benchmarks")
    parser.add_argument("--src", type=Path, required=True, help="Path to the package src directory")
    parser.add_argument("--agents", default="1,10,50,100")
    parser.add_argument("--duration", type=float, default=5.0)
    parser.add_argument("--warmup", type=int, default=2)
    parser.add_argument("--runs", type=int, default=10)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    _install_src(args.src)
    payload = asyncio.run(
        run_repeated(
            agent_counts=[int(item) for item in args.agents.split(",") if item],
            duration=args.duration,
            warmup=args.warmup,
            runs=args.runs,
        )
    )
    rendered = json.dumps(payload, indent=2)
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(rendered + "\n", encoding="utf-8")
    print(rendered)


if __name__ == "__main__":
    main()
