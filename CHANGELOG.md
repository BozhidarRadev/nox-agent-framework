# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project aims to follow Semantic Versioning.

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
