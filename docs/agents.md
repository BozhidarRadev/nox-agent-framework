# Writing agents

```python
from nox_agent import Agent, AgentContext

class MyAgent(Agent):
    name = "my-agent"
    interval_seconds = 2.0
    depends_on = ()
    subscriptions = ("research.completed",)

    async def setup(self, ctx: AgentContext) -> None:
        self.resource = "ready"

    async def run_once(self, ctx: AgentContext) -> dict[str, str]:
        await ctx.publish("my-agent.done", {"status": "ok"})
        return {"status": "ok"}

    async def on_event(self, event, ctx: AgentContext) -> None:
        ctx.logger.info("received", topic=event.topic)
```

Rules:

- `name` must be unique within an orchestrator.
- `run_once` should be cancellable and should not block the event loop.
- Raise an exception to signal cycle failure.
- Keep secrets out of event payloads and logs.
- `handle_task` is used by `Orchestrator.submit()`. The default implementation calls `run_once`.
- Event handlers should finish promptly or configure `event_handler_timeout_seconds`.
