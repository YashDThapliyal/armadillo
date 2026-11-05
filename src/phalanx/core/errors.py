"""Typed error hierarchy. Callers decide what to do by class, never by inspecting messages.

The split that matters is transient (retrying the same operation may succeed) versus permanent
(retrying cannot help). Retry loops catch ``TransientError`` and nothing else.
"""

from __future__ import annotations


class PhalanxError(Exception):
    """Base class for every error Phalanx raises on purpose."""


class TransientError(PhalanxError):
    """The operation may succeed if retried unchanged."""


class PermanentError(PhalanxError):
    """Retrying the same operation cannot succeed."""


# Storage
class DatabaseUnavailableError(TransientError):
    """A connection dropped, timed out, or could not be acquired."""


class SerializationConflictError(TransientError):
    """A transaction lost a serialization conflict or deadlock and was rolled back."""


class LeaseLostError(PermanentError):
    """The caller's fencing token is stale: another claim superseded it, or the task is finished.

    Permanent for this holder. The worker must drop the task, because someone else owns it now.
    """

    def __init__(self, task_id: str, lease_version: int) -> None:
        super().__init__(f"lease lost on task {task_id} at version {lease_version}")
        self.task_id = task_id
        self.lease_version = lease_version


class NotFoundError(PermanentError):
    """A run, task, or other record referenced by ID does not exist."""


class EvidenceNotFoundError(NotFoundError):
    """A finding cited evidence that is not in the evidence store."""


class FindingRejectedError(PermanentError):
    """A finding broke the evidence rule or failed validation and will not be recorded."""


class MigrationError(PermanentError):
    """A database migration failed or the migration history is inconsistent."""


# Models
class ModelTimeoutError(TransientError):
    """A model provider did not answer within the deadline."""


class ModelRateLimitedError(TransientError):
    """A model provider returned a rate limit response."""

    def __init__(self, message: str, retry_after_s: float | None = None) -> None:
        super().__init__(message)
        self.retry_after_s = retry_after_s


class ModelServerError(TransientError):
    """A model provider returned a 5xx response or dropped the connection."""


class ModelContentFlaggedError(PermanentError):
    """A provider's content moderation refused the request (e.g. OpenAI HTTP 400 "cybersecurity").

    A respected refusal, not a transient fault: the router does not retry it with identical content
    nor route it to another provider to evade the refusal. It is distinct from ``ModelRequestError``
    (a malformed request) and from ``ModelRefusedError`` (the model's own in-band refusal); this one
    is the provider's moderation turning the request away before the model answers.
    """


class ModelRequestError(PermanentError):
    """A model provider rejected the request itself, for example with a 400 or 401."""


class MalformedModelOutputError(PermanentError):
    """Model output still failed schema validation after the allowed re-prompts."""


class ProvidersExhaustedError(TransientError):
    """Every configured provider failed. Transient because a later attempt of the task may work."""


class BudgetExhaustedError(PermanentError):
    """The run's dollar budget cannot cover the requested reservation."""


# Agents, supervisor, and simulator
class StepBudgetExceededError(PermanentError):
    """An agent used all of its tool-use steps without producing a final result."""


class SupervisorError(PermanentError):
    """The supervisor could not reach a decision. The gate treats this as a deny."""


class InvalidToolCallError(PermanentError):
    """A tool call is malformed or names a tool the simulator does not implement."""


class ScenarioInvalidError(PermanentError):
    """A scenario file failed to load or failed validation."""
