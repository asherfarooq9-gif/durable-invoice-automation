"""Configuration from environment variables. A missing or malformed value stops the service at startup."""

from datetime import timedelta
from typing import Annotated

from pydantic import BaseModel, Field, SecretStr
from pydantic_settings import BaseSettings

from invoiceflow.domain import ApprovalPolicy, Role


class ApiKey(BaseModel):
    """Only the SHA-256 of a key is configured, so the configuration does not hold usable keys."""

    sha256: Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")]
    roles: Annotated[list[Role], Field(min_length=1)]


class DatabaseSettings(BaseSettings):
    database_url: SecretStr


class TemporalSettings(BaseSettings):
    temporal_address: str = "localhost:7233"
    temporal_namespace: str = "default"
    task_queue: str = "invoices"


class ApiSettings(DatabaseSettings, TemporalSettings):
    api_keys: Annotated[dict[str, ApiKey], Field(min_length=1)]
    reminder_every: timedelta = ApprovalPolicy().reminder_every
    escalate_after: timedelta = ApprovalPolicy().escalate_after
    expire_after_escalation: timedelta = ApprovalPolicy().expire_after_escalation

    def approval_policy(self) -> ApprovalPolicy:
        return ApprovalPolicy(
            reminder_every=self.reminder_every,
            escalate_after=self.escalate_after,
            expire_after_escalation=self.expire_after_escalation,
        )


class WorkerSettings(DatabaseSettings, TemporalSettings):
    provider_url: str
    provider_api_key: SecretStr
    provider_timeout_seconds: Annotated[float, Field(gt=0, le=8)] = 2.0
    auto_approve_limit_minor: Annotated[int, Field(ge=0)] = 100_000
    auto_approve_daily_limit_minor: Annotated[int, Field(ge=0)] = 300_000  # per vendor, any 24 hours
    max_concurrent_activities: Annotated[int, Field(gt=0)] = 20


class ProviderSettings(DatabaseSettings):
    provider_api_key: SecretStr
    fault_seed: int = 0
    fault_percent: Annotated[int, Field(ge=0, le=90)] = 0
    hang_seconds: Annotated[float, Field(ge=0)] = 4.0
