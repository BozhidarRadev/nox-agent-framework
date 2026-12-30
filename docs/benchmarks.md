# Benchmarks

`benchmarks/run.py` measures synthetic in-process agents with the standard library only.

## Method

- Same machine: macOS 26.6.2 arm64, CPython 3.13.15
- Configurations: 1, 10, 50, and 100 lightweight agents
- Throughput window: 0.5 seconds
- Agent interval: 0.01 seconds
- Each agent publishes one event per cycle
- v0.1.0 was measured from commit `aeb3e9e` in an isolated worktree
- v0.2.0 was measured from the development tree after reliability changes
- One run per version; results vary with machine load

Startup is the time from `start()` until every agent finishes `setup()`. Throughput is cycles or events divided by the 0.5 second window. Event latency is publish-to-handler-return on a dedicated bus with 200 samples. Recovery is the time from start until a single synthetic failure recovers. Shutdown is `stop()` duration. CPU uses process time. Memory uses `tracemalloc`.

These numbers describe this machine and these synthetic agents only. They are not a scalability claim beyond the tested configurations.

## v0.1.0

| Agents | Startup s | Cycles/s | Events/s | Recovery s | Shutdown s | Event p95 ms | Peak memory bytes |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 0.001027 | 88.0 | 180.0 | 0.023368 | 0.000392 | 0.056958 | 80335 |
| 10 | 0.003544 | 700.0 | 1422.0 | 0.022904 | 0.000467 | 0.032125 | 302582 |
| 50 | 0.008303 | 2900.0 | 5902.0 | 0.027421 | 0.001261 | 0.029208 | 1150220 |
| 100 | 0.015989 | 4610.0 | 9422.0 | 0.037295 | 0.002472 | 0.026667 | 1892441 |

## v0.2.0 development

| Agents | Startup s | Cycles/s | Events/s | Recovery s | Shutdown s | Event p95 ms | Peak memory bytes |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 0.001065 | 86.0 | 176.0 | 0.023452 | 0.000323 | 0.098417 | 90614 |
| 10 | 0.003779 | 680.0 | 1382.0 | 0.023088 | 0.002048 | 0.151084 | 296626 |
| 50 | 0.014696 | 2710.0 | 5522.0 | 0.027449 | 0.001176 | 0.033750 | 1099611 |
| 100 | 0.018048 | 4400.0 | 9002.0 | 0.042193 | 0.002578 | 0.033500 | 1849378 |

## Interpretation

v0.2.0 adds queue backpressure, nested-publish tracking, stall bookkeeping, and bounded task history. On this run, cycle throughput stayed in the same range as v0.1.0 and did not show a consistent speedup. Event latency remained well below 1 ms. The 100-agent recovery measurement was 0.042 s on v0.2.0 versus 0.037 s on v0.1.0. An earlier v0.2.0 run on the same machine recorded 0.176 s recovery for 100 agents, which shows single-run variance.

Use `python benchmarks/run.py --agents 1,10,50,100 --duration 0.5` to reproduce the procedure.
