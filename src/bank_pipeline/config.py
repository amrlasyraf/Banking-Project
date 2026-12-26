"""All pipeline settings, read from environment variables.

Every setting has a local default so the stack starts from a fresh clone with no
`.env` file. The defaults are demo values for this local stack, never real secrets.
"""
from __future__ import annotations

import os
from dataclasses import dataclass, field
from zoneinfo import ZoneInfo

# Malaysia time is the business time zone everywhere.
MYT = ZoneInfo("Asia/Kuala_Lumpur")


def _env(name: str, default: str) -> str:
    return os.environ.get(name, default)


@dataclass(frozen=True)
class Settings:
    # Object storage (SeaweedFS through its S3 API)
    s3_endpoint: str = field(default_factory=lambda: _env("S3_ENDPOINT", "http://seaweedfs:8333"))
    s3_region: str = field(default_factory=lambda: _env("S3_REGION", "us-east-1"))
    s3_bucket: str = field(default_factory=lambda: _env("S3_BUCKET", "lakehouse"))
    s3_access_key: str = field(default_factory=lambda: _env("S3_ACCESS_KEY", "pipeline-local"))
    s3_secret_key: str = field(default_factory=lambda: _env("S3_SECRET_KEY", "pipeline-local-secret"))
    s3_analyst_access_key: str = field(default_factory=lambda: _env("S3_ANALYST_ACCESS_KEY", "analyst-local"))
    s3_analyst_secret_key: str = field(default_factory=lambda: _env("S3_ANALYST_SECRET_KEY", "analyst-local-secret"))

    # Platform Postgres: control tables and the Iceberg catalog
    platform_host: str = field(default_factory=lambda: _env("PLATFORM_DB_HOST", "platform-db"))
    platform_port: int = field(default_factory=lambda: int(_env("PLATFORM_DB_PORT", "5432")))
    platform_user: str = field(default_factory=lambda: _env("PLATFORM_DB_USER", "platform"))
    platform_password: str = field(default_factory=lambda: _env("PLATFORM_DB_PASSWORD", "platform-local"))
    analyst_db_password: str = field(default_factory=lambda: _env("ANALYST_DB_PASSWORD", "analyst-local"))

    # Source system: the simulated core-banking database
    source_host: str = field(default_factory=lambda: _env("SOURCE_DB_HOST", "source-db"))
    source_port: int = field(default_factory=lambda: int(_env("SOURCE_DB_PORT", "5432")))
    source_db: str = field(default_factory=lambda: _env("SOURCE_DB_NAME", "core_banking"))
    source_user: str = field(default_factory=lambda: _env("SOURCE_DB_USER", "core_banking"))
    source_password: str = field(default_factory=lambda: _env("SOURCE_DB_PASSWORD", "core-banking-local"))

    # Extract behaviour
    extract_overlap_minutes: int = field(default_factory=lambda: int(_env("EXTRACT_OVERLAP_MINUTES", "5")))

    # BNM OpenAPI
    bnm_base_url: str = field(default_factory=lambda: _env("BNM_BASE_URL", "https://api.bnm.gov.my/public"))
    fx_currencies: tuple[str, ...] = field(
        default_factory=lambda: tuple(_env("FX_CURRENCIES", "USD,SGD,JPY").split(","))
    )
    history_days: int = field(default_factory=lambda: int(_env("HISTORY_DAYS", "7")))

    # dbt build output and the DuckDB working copy
    duckdb_path: str = field(default_factory=lambda: _env("DUCKDB_PATH", "/opt/airflow/state/warehouse.duckdb"))

    # Iceberg maintenance
    snapshot_retention_days: int = field(default_factory=lambda: int(_env("ICEBERG_SNAPSHOT_RETENTION_DAYS", "30")))

    @property
    def s3_host(self) -> str:
        """Endpoint without the scheme, which is the form DuckDB expects."""
        return self.s3_endpoint.split("://", 1)[-1]

    def platform_dsn(self, database: str) -> str:
        return (
            f"postgresql://{self.platform_user}:{self.platform_password}"
            f"@{self.platform_host}:{self.platform_port}/{database}"
        )

    @property
    def source_dsn(self) -> str:
        return (
            f"postgresql://{self.source_user}:{self.source_password}"
            f"@{self.source_host}:{self.source_port}/{self.source_db}"
        )

    @property
    def catalog_uri(self) -> str:
        return (
            f"postgresql+psycopg2://{self.platform_user}:{self.platform_password}"
            f"@{self.platform_host}:{self.platform_port}/iceberg_catalog"
        )


def get_settings() -> Settings:
    return Settings()
