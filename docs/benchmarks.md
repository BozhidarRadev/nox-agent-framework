# Benchmarks

Use `benchmarks/compare.py` for repeated comparisons and `benchmarks/run.py` for a single diagnostic run. Both use only the standard library.

## Method

- Same machine: macOS 26.6.2 arm64, CPython 3.13.15
- Same interpreter and harness for both versions
- v0.1.0 source: commit `aeb3e9e`
- v0.2.0 source: the development tree under validation
- Configurations: 1, 10, 50, and 100 lightweight agents
- Warm-up: 2 runs per configuration
- Measured runs: 10 per configuration
- Throughput window: 5 seconds
- Agent interval: 0.01 seconds
- Each agent publishes one event per cycle
- Event latency: 200 publishes per measured run on a dedicated bus

Reported statistics are median, p95, minimum, maximum, and coefficient of variation across the 10 measured runs. These numbers describe this machine and these synthetic agents only.

## Repeated comparison

### Cycle throughput, cycles/s

| Agents | v0.1.0 median | v0.1.0 p95 | v0.1.0 min–max | v0.1.0 CV | v0.2.0 median | v0.2.0 p95 | v0.2.0 min–max | v0.2.0 CV |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 82.4 | 83.0 | 82.0–83.0 | 0.004 | 75.7 | 76.4 | 74.6–76.4 | 0.007 |
| 10 | 611.5 | 628.0 | 604.4–628.0 | 0.017 | 549.0 | 584.0 | 542.0–584.0 | 0.029 |
| 50 | 2560.7 | 2793.0 | 2529.8–2793.0 | 0.029 | 2741.7 | 2763.4 | 2740.0–2763.4 | 0.003 |
| 100 | 4267.9 | 4338.8 | 4074.6–4338.8 | 0.018 | 4212.6 | 4449.4 | 3968.4–4449.4 | 0.033 |

### Event latency, median of per-run median, ms

| Agents | v0.1.0 | v0.2.0 |
| ---: | ---: | ---: |
| 1 | 0.098 | 0.134 |
| 10 | 0.091 | 0.114 |
| 50 | 0.032 | 0.039 |
| 100 | 0.030 | 0.039 |

### Recovery, shutdown, CPU, memory

| Agents | Recovery v0.1.0 / v0.2.0 s | Shutdown v0.1.0 / v0.2.0 s | CPU v0.1.0 / v0.2.0 s | Peak memory v0.1.0 / v0.2.0 bytes |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 0.026 / 0.028 | 0.0008 / 0.0011 | 0.503 / 0.556 | 108366 / 111114 |
| 10 | 0.026 / 0.026 | 0.0014 / 0.0015 | 1.795 / 1.966 | 488647 / 470988 |
| 50 | 0.028 / 0.028 | 0.0017 / 0.0012 | 2.281 / 2.295 | 2109432 / 2079327 |
| 100 | 0.040 / 0.044 | 0.0032 / 0.0028 | 2.964 / 3.355 | 4092319 / 3926069 |

## Investigation of the 1-agent and 10-agent throughput gap

The first 10-run suite recorded lower 1-agent and 10-agent throughput on v0.2.0. That gap was investigated and not treated as a confirmed runtime regression:

- Isolated 5-second throughput runs, without the rest of the harness, measured 90.4 vs 90.4 cycles/s for 1 agent and 888 vs 886 cycles/s for 10 agents.
- A later harness recheck measured 89.2 vs 89.0 cycles/s for 1 agent.
- A publish microbenchmark measured about 4.4 µs vs 5.3 µs median publish time.
- The 50-agent suite moved in the opposite direction.

The extra publish work comes from queue backpressure, same-task nested publish tracking, and the recursion depth bound. Those checks stay in place. Reliability was not reduced to chase the unreproduced gap.

Reproduce with:

```bash
python benchmarks/compare.py --src src --agents 1,10,50,100 --duration 5 --warmup 2 --runs 10
```

## Endurance

`benchmarks/endurance.py` repeats a 100-agent stress cycle that includes nested publication, queue saturation, cancellation during publication, crash recovery, pause/resume, and shutdown.

A 900.33 second run completed 2123 iterations with `ok: true`, no leftover tasks, and no recorded failures. Traced memory after warmup had an early-sample median of 883745 bytes and a late-sample median of 929376 bytes. Peak traced memory was 1684875 bytes. The small late rise is consistent with allocator growth during a long process and is not unbounded.

```bash
python benchmarks/endurance.py --seconds 900
```
