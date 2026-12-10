"""Centralised, environment-driven configuration.

Design rules:
* Every setting comes from environment variables (optionally loaded from a local
  ``.env`` file that is gitignored).
* Secrets have **no default value**: accessing a missing password raises a clear
  error instead of silently connecting with a hardcoded credential.
* Paths are resolved relative to the project root so the same code runs on the
  Windows host and inside the Linux containers (where the repo is mounted at
  ``/opt/platform``).
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from functools import lru_cache
from pathlib import Path

from dotenv import load_dotenv

PROJECT_ROOT = Path(os.getenv("MIOP_PROJECT_ROOT", Path(__file__).resolve().parents[3]))


class MissingSettingError(RuntimeError):
    """Raised when a required (usually secret) setting is not configured."""


def _required(name: str) -> str:
    value = os.getenv(name)
    if not value or value == "change_me":
        raise MissingSettingError(f"Environment variable {name} is not set. Copy .env.example to .env and fill it in.")
    return value


def _bool(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "y", "on"}


@dataclass(frozen=True)
class PostgresSettings:
    """Connection parameters for the PostgreSQL instance (no secret stored at import)."""

    host: str
    port: int
    database: str
    user: str
    password_env: str = field(repr=False)

    @property
    def password(self) -> str:
        """Read the password lazily so that missing secrets only fail when used."""
        return _required(self.password_env)

    def dsn_kwargs(self) -> dict[str, object]:
        """Keyword arguments for ``psycopg2.connect``."""
        return {
            "host": self.host,
            "port": self.port,
            "dbname": self.database,
            "user": self.user,
            "password": self.password,
            "connect_timeout": 10,
            "application_name": "miop",
        }

    def jdbc_url(self) -> str:
        """JDBC URL used by Spark."""
        return f"jdbc:postgresql://{self.host}:{self.port}/{self.database}"


@dataclass(frozen=True)
class LakePaths:
    """Physical layout of the local data lake."""

    root: Path

    @property
    def raw(self) -> Path:
        """Landing zone: files dropped by source systems (CSV / JSON)."""
        return self.root / "raw"

    @property
    def sources(self) -> Path:
        """Backing data of simulated source systems (OLTP seed, external API)."""
        return self.root / "sources"

    @property
    def bronze(self) -> Path:
        return self.root / "bronze"

    @property
    def silver(self) -> Path:
        return self.root / "silver"

    @property
    def gold(self) -> Path:
        return self.root / "gold"

    @property
    def state(self) -> Path:
        """Pipeline state: ingestion manifests, watermarks, run metadata."""
        return self.root / "_state"


@dataclass(frozen=True)
class Settings:
    """Top-level settings object."""

    project_root: Path
    lake: LakePaths
    reports_dir: Path
    warehouse: PostgresSettings
    api_reader: PostgresSettings
    external_api_url: str
    spark_driver_memory: str
    spark_shuffle_partitions: int
    lake_use_delta: bool
    log_level: str
    log_format: str
    bronze_retention_days: int = 30
    delta_vacuum_retention_hours: int = 168

    @property
    def pii_hash_salt(self) -> str:
        """Secret salt for hashing personal identifiers (read lazily, no default)."""
        return _required("PII_HASH_SALT")


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Build the settings once per process (``.env`` values never override real env vars)."""
    load_dotenv(PROJECT_ROOT / ".env", override=False)

    host = os.getenv("PG_HOST", "localhost")
    port = int(os.getenv("PG_PORT", "5433"))
    database = os.getenv("WAREHOUSE_DB", "industrial_ops")
    data_root = Path(os.getenv("MIOP_DATA_DIR", PROJECT_ROOT / "data"))

    return Settings(
        project_root=PROJECT_ROOT,
        lake=LakePaths(root=data_root),
        reports_dir=Path(os.getenv("MIOP_REPORTS_DIR", PROJECT_ROOT / "quality" / "reports")),
        warehouse=PostgresSettings(
            host=host,
            port=port,
            database=database,
            user=os.getenv("WAREHOUSE_USER", "miop_etl"),
            password_env="WAREHOUSE_PASSWORD",
        ),
        api_reader=PostgresSettings(
            host=host,
            port=port,
            database=database,
            user=os.getenv("API_DB_USER", "miop_reader"),
            password_env="API_DB_PASSWORD",
        ),
        external_api_url=os.getenv("EXTERNAL_API_URL", "http://localhost:8001").rstrip("/"),
        spark_driver_memory=os.getenv("SPARK_DRIVER_MEMORY", "3g"),
        spark_shuffle_partitions=int(os.getenv("SPARK_SHUFFLE_PARTITIONS", "8")),
        lake_use_delta=_bool("LAKE_USE_DELTA", True),
        log_level=os.getenv("LOG_LEVEL", "INFO"),
        log_format=os.getenv("LOG_FORMAT", "json"),
        bronze_retention_days=int(os.getenv("BRONZE_RETENTION_DAYS", "30")),
        delta_vacuum_retention_hours=int(os.getenv("DELTA_VACUUM_RETENTION_HOURS", "168")),
    )
