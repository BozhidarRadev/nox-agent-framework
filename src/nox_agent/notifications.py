"""Optional incident notifiers. Failures never interrupt the runtime."""

from __future__ import annotations

import json
import os
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any, Protocol
from urllib import error, parse, request

from nox_agent.logging import StructuredLogger, get_logger


@dataclass(frozen=True, slots=True)
class Incident:
    title: str
    severity: str
    agent: str | None = None
    details: dict[str, Any] = field(default_factory=dict)
    created_at: str = field(default_factory=lambda: datetime.now(UTC).isoformat())

    def render(self) -> str:
        agent = f" agent={self.agent}" if self.agent else ""
        return f"[{self.severity}] {self.title}{agent}"


class Notifier(Protocol):
    async def send(self, incident: Incident) -> None: ...


class NullNotifier:
    async def send(self, incident: Incident) -> None:
        return None


class MemoryNotifier:
    """Collect incidents in memory. Useful for tests and local examples."""

    def __init__(self) -> None:
        self.incidents: list[Incident] = []

    async def send(self, incident: Incident) -> None:
        self.incidents.append(incident)


class LoggingNotifier:
    def __init__(self, logger: StructuredLogger | None = None) -> None:
        self._logger = logger or get_logger("notifications")

    async def send(self, incident: Incident) -> None:
        self._logger.warning(
            "incident",
            title=incident.title,
            severity=incident.severity,
            agent=incident.agent,
            details=incident.details,
        )


class CompositeNotifier:
    """Deliver to every notifier. One failure does not block the others."""

    def __init__(self, notifiers: list[Notifier], logger: StructuredLogger | None = None) -> None:
        self._notifiers = list(notifiers)
        self._logger = logger or get_logger("notifications")
        self.failures = 0

    async def send(self, incident: Incident) -> None:
        for notifier in self._notifiers:
            try:
                await notifier.send(incident)
            except Exception as error:
                self.failures += 1
                self._logger.error(
                    "notification delivery failed",
                    notifier=type(notifier).__name__,
                    error_type=type(error).__name__,
                    title=incident.title,
                )


class TelegramNotifier:
    """Optional Telegram delivery using environment credentials.

    Reads ``NOX_TELEGRAM_BOT_TOKEN`` and ``NOX_TELEGRAM_CHAT_ID``. Values are
    never written to logs. Network or API failures raise to the caller so a
    composite notifier can isolate them.
    """

    def __init__(
        self,
        *,
        token: str | None = None,
        chat_id: str | None = None,
        timeout_seconds: float = 5.0,
        api_base: str = "https://api.telegram.org",
    ) -> None:
        self._token = token if token is not None else os.environ.get("NOX_TELEGRAM_BOT_TOKEN", "")
        self._chat_id = chat_id if chat_id is not None else os.environ.get("NOX_TELEGRAM_CHAT_ID", "")
        self._timeout = timeout_seconds
        self._api_base = api_base.rstrip("/")
        if not self._token or not self._chat_id:
            raise ValueError("Telegram notifier requires NOX_TELEGRAM_BOT_TOKEN and NOX_TELEGRAM_CHAT_ID")

    async def send(self, incident: Incident) -> None:
        import asyncio

        await asyncio.to_thread(self._send_sync, incident)

    def _send_sync(self, incident: Incident) -> None:
        url = f"{self._api_base}/bot{self._token}/sendMessage"
        body = parse.urlencode({"chat_id": self._chat_id, "text": incident.render()}).encode("utf-8")
        req = request.Request(url, data=body, method="POST")
        try:
            with request.urlopen(req, timeout=self._timeout) as response:
                payload = json.loads(response.read().decode("utf-8"))
        except error.URLError as exc:
            raise RuntimeError("Telegram notification request failed") from exc
        if not payload.get("ok"):
            raise RuntimeError("Telegram notification was rejected")
