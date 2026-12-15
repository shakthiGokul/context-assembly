from pathlib import Path
from typing import Literal

from pydantic import Field, SecretStr
from pydantic_settings import (
    BaseSettings,
    SettingsConfigDict,
)

AppEnv = Literal["dev"]
Source = Literal["databricks", "local"]
KafkaAuth = Literal["plaintext", "msk_iam", "sasl_scram"]
LogLevel = Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file_encoding="utf-8",
        case_sensitive=True,
        env_ignore_empty=True,
        extra="forbid",
        frozen=True,
    )

    APP_ENV: AppEnv = "dev"

    # --- Scheduling ---
    POLL_INTERVAL_SECONDS: float = Field(default=60, gt=0)
    SETTLE_SECONDS: float = Field(default=30, ge=0)
    BATCH_SIZE: int = Field(default=500, ge=1, le=10_000)
    MAX_BATCHES_PER_CYCLE: int = Field(default=20, ge=1)
    MAX_BACKOFF_SECONDS: float = Field(default=300, gt=0)

    # --- Source ---
    SOURCE: Source = "databricks"
    REGISTRY_DIR: Path = Path("registry/signals")

    # --- Databricks (SOURCE=databricks) ---
    DATABRICKS_SERVER_HOSTNAME: str | None = None
    DATABRICKS_HTTP_PATH: str | None = None
    DATABRICKS_TOKEN: SecretStr | None = None
    DATABRICKS_CLIENT_ID: str | None = None
    DATABRICKS_CLIENT_SECRET: SecretStr | None = None
    DATABRICKS_CATALOG: str = "main"
    DATABRICKS_SCHEMA: str = "retail"
    ONTOLOGY_TABLE: str = "main.ontology.ontology_versions"
