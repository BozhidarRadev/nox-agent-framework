"""Heartbeat tracking and stale-agent detection."""

from __future__ import annotations

from dataclasses import dataclass
from time import monotonic

from nox_agent.errors import ConfigurationError


@dataclass
class HeartbeatRecord:
    agent: str
    last_beat_monotonic: float
    beats: int = 0

    def age(self, now: float | None = None) -> float:
        current = monotonic() if now is None else now
        return max(0.0, current - self.last_beat_monotonic)


class HeartbeatMonitor:
    """Record liveness pulses and report agents whose pulses are stale."""

    def __init__(self, timeout_seconds: float) -> None:
        if timeout_seconds <= 0:
            raise ConfigurationError("heartbeat timeout must be > 0")
        self.timeout_seconds = timeout_seconds
        self._records: dict[str, HeartbeatRecord] = {}

    def beat(self, agent: str, *, now: float | None = None) -> HeartbeatRecord:
        current = monotonic() if now is None else now
        record = self._records.get(agent)
        if record is None:
            record = HeartbeatRecord(agent=agent, last_beat_monotonic=current, beats=1)
            self._records[agent] = record
        else:
            record.last_beat_monotonic = current
            record.beats += 1
        return record

    def forget(self, agent: str) -> None:
        self._records.pop(agent, None)

    def age(self, agent: str, *, now: float | None = None) -> float | None:
        record = self._records.get(agent)
        if record is None:
            return None
        return record.age(now)

    def is_stale(self, agent: str, *, now: float | None = None) -> bool:
        age = self.age(agent, now=now)
        if age is None:
            return True
        return age > self.timeout_seconds

    def stale_agents(self, *, now: float | None = None) -> list[str]:
        current = monotonic() if now is None else now
        return [name for name in self._records if self.is_stale(name, now=current)]

    def snapshot(self, *, now: float | None = None) -> dict[str, dict[str, float | int | bool]]:
        current = monotonic() if now is None else now
        return {
            name: {
                "beats": record.beats,
                "age_seconds": round(record.age(current), 3),
                "stale": record.age(current) > self.timeout_seconds,
            }
            for name, record in self._records.items()
        }
