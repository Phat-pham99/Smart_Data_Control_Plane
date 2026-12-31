from __future__ import annotations

from functools import lru_cache

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Runtime configuration loaded from the environment and ``.env``."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        case_sensitive=False,
    )

    app_name: str = "Explainable Data Lifecycle Control Plane"
    environment: str = "development"
    debug: bool = False

    database_url: str = "postgresql+psycopg://lifecycle:lifecycle@localhost:5432/lifecycle"
    redis_url: str = "redis://localhost:6379/0"

    celery_broker_url: str | None = None
    celery_result_backend: str | None = None

    s3_region: str = "us-east-1"
    s3_bucket: str = "lifecycle-dev"
    s3_endpoint_url: str | None = None
    s3_public_endpoint_url: str | None = None
    s3_staging_bucket: str = "lifecycle-staging"
    s3_archive_bucket: str = "lifecycle-archive"
    max_upload_bytes: int = Field(default=10 * 1024 * 1024, ge=1, le=1024 * 1024 * 1024)
    signed_url_seconds: int = Field(default=300, ge=30, le=3600)
    dependency_timeout_seconds: int = Field(default=3, ge=1, le=30)
    aws_access_key_id: str | None = None
    aws_secret_access_key: str | None = None

    admin_api_key: str | None = None

    archive_policy_name: str = "archive-completed-cold-datasets"
    job_max_attempts: int = Field(default=5, ge=1, le=20)
    object_lock_wait_seconds: float = Field(default=2, ge=0, le=10)

    worker_aws_access_key_id: str | None = None
    worker_aws_secret_access_key: str | None = None
    reconciler_aws_access_key_id: str | None = None
    reconciler_aws_secret_access_key: str | None = None
    poll_batch_size: int = Field(default=20, ge=1, le=500)
    poll_interval_seconds: float = Field(default=2, ge=0.1, le=300)
    retry_base_seconds: float = Field(default=2, ge=0.1, le=300)
    retry_cap_seconds: float = Field(default=60, ge=1, le=3600)
    retry_jitter_ratio: float = Field(default=0.25, ge=0, le=1)
    reconcile_batch_size: int = Field(default=50, ge=1, le=500)
    reconcile_grace_seconds: int = Field(default=900, ge=0, le=86400)
    reconcile_stuck_seconds: int = Field(default=300, ge=1, le=86400)

    notification_channel: str = Field(
        default="lifecycle:jobs:v1", min_length=1, max_length=128, pattern=r"^[A-Za-z0-9:._-]+$"
    )
    api_publish_timeout_ms: int = Field(default=200, ge=10, le=5000)
    worker_redis_timeout_seconds: float = Field(default=2, ge=0.1, le=30)
    outbox_max_attempts: int = Field(default=20, ge=1, le=100)
    outbox_lease_seconds: float = Field(default=30, ge=1, le=600)
    outbox_batch_size: int = Field(default=50, ge=1, le=500)
    hint_queue_size: int = Field(default=100, ge=1, le=10000)

    @property
    def broker_url(self) -> str:
        return self.celery_broker_url or self.redis_url

    @property
    def result_backend(self) -> str:
        return self.celery_result_backend or self.redis_url


@lru_cache
def get_settings() -> Settings:
    return Settings()
