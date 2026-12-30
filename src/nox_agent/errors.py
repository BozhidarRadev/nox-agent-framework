"""Framework-specific exceptions with actionable messages."""

from __future__ import annotations


class NoxError(Exception):
    """Base error for the NOX agent framework."""


class ConfigurationError(NoxError, ValueError):
    """Raised when configuration values are missing, malformed, or inconsistent."""


class AgentRegistrationError(NoxError, ValueError):
    """Raised when an agent cannot be registered."""


class LifecycleError(NoxError, RuntimeError):
    """Raised when a lifecycle transition is not allowed."""


class DuplicateExecutionError(NoxError, RuntimeError):
    """Raised when a task or cycle would run more than once concurrently."""


class InstanceLockError(NoxError, RuntimeError):
    """Raised when another process already holds the runtime lock."""


class RetryExhaustedError(NoxError, RuntimeError):
    """Raised when a bounded retry policy has no remaining attempts."""

    def __init__(self, message: str, *, attempts: int, last_error: BaseException | None = None) -> None:
        super().__init__(message)
        self.attempts = attempts
        self.last_error = last_error


class HeartbeatTimeoutError(NoxError, RuntimeError):
    """Raised when an agent heartbeat exceeds the configured timeout."""


class DependencyError(NoxError, RuntimeError):
    """Raised when an agent dependency is missing or has failed."""


class TaskRejectedError(NoxError, RuntimeError):
    """Raised when a task cannot be accepted by the target agent."""


class EventDeliveryError(NoxError, RuntimeError):
    """Raised when event delivery cannot proceed safely."""
