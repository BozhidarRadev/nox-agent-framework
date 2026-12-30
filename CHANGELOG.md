# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project aims to follow Semantic Versioning.

## [0.2.0] - 2026-12-30

### Added

- Configurable task, event-handler, and stall timeouts
- Bounded completed-task history for duplicate protection
- Event-bus backpressure with nested-publish safety
- Stalled-agent detection and richer health snapshots
- Idempotent pause, resume, and shutdown
- Restart of a stopped orchestrator without reconstructing agents
- Synthetic benchmark suite for startup, throughput, latency, recovery, and shutdown
- Mixed-failure example, troubleshooting guide, migration guide, and future-issue drafts
- Bounded recursive event publication

### Changed

- `submit()` rejects tasks unless the target agent is running or paused
- Event history retains a bounded number of topics
- Signal handlers request a full runtime shutdown
- Disabling failure isolation now stops the runtime after a terminal agent failure
- CI covers Linux, macOS, and Windows on Python 3.11, 3.12, and 3.13, plus package build verification

### Fixed

- Nested event publication could deadlock when the event queue was saturated
- Completed scheduler task IDs grew without a bound
- Repeated stale-heartbeat incidents were emitted on every health check
- Event subscriptions could remain after an agent stopped
- Configuration read errors from the CLI were not reported cleanly
- Event publication scheduled onto another task could bypass queue backpressure
- Recursive event chains could raise `RecursionError`
- Stall-detection test waited on the health snapshot before the health-loop incident was recorded

## [0.1.0] - 2026-12-30

### Added

- Agent interface with setup, cycle execution, event handling, and teardown hooks
- Orchestrator with registration, start, stop, pause, and resume
- Event bus with topic and wildcard routing
- Heartbeat monitoring, health summaries, and isolated agent failure handling
- Bounded retries with exponential backoff
- Single-instance file locking
- Duplicate task and cycle protection
- Structured JSON logging with secret redaction
- In-process metrics for cycles, durations, successes, and failures
- Optional notification adapters, including a Telegram notifier that reads credentials from the environment
- SQLite busy/locked retry helper
- Local examples for research, processing, monitoring, reporting, recovery, and a multi-agent workflow
- Automated tests, linting, type checking, and CI workflow
