# Future development issue drafts

These drafts are for owner review. They are not published automatically. They describe possible v0.3.0 work and are not implemented.

Recommended v0.3.0 order:

1. Optional persistent task journal
2. Optional metrics export
3. Optional subprocess agent isolation
4. Additional notification adapters
5. Optional LLM adapter boundary kept outside the core package

## Persistent task journals

**Title:** Add an optional persistent task journal

**Body:**
The current runtime keeps completed task IDs in memory and bounds that history with `completed_task_limit`. A process restart forgets completed work. An optional journal could record accepted, completed, and failed task IDs on disk so duplicate protection survives restarts. The journal should remain optional, use the standard library, and avoid storing secrets from task payloads by default.

## Optional LLM integrations

**Title:** Document an optional LLM adapter boundary

**Body:**
The core runtime intentionally has no model SDK dependency. A separate optional package or example could show how an agent calls a local or remote model while keeping credentials in the environment, timeouts in `RuntimeConfig`, and failures inside the existing recovery path. The core package should stay free of mandatory LLM dependencies.

## Metrics export

**Title:** Add optional metrics export

**Body:**
`MetricsRegistry` currently exposes in-process snapshots. An optional exporter could write those snapshots to a local JSON file or stdout on an interval. Prometheus or StatsD support should remain optional and must not become a runtime dependency.

## Subprocess isolation

**Title:** Explore optional subprocess agent isolation

**Body:**
Agents currently share one process and event loop. A blocked native call can delay heartbeats for every agent. An optional subprocess adapter could run selected agents in child processes with explicit start, heartbeat, and shutdown contracts. The in-process runtime should remain the default.

## Additional notification adapters

**Title:** Add optional notification adapters

**Body:**
`CompositeNotifier` already isolates adapter failures. Additional adapters, such as a local file sink or webhook, could follow the same `Notifier` protocol. Credentials must come from the environment, and adapter failures must not stop the runtime.
