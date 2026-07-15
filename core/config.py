"""Application configuration loaded from environment variables."""

from __future__ import annotations

import os
from dataclasses import dataclass
from typing import Mapping

DEFAULT_DATABASE_URL = "sqlite+aiosqlite:///./ugly.db"
DEFAULT_RABBITMQ_URL = "amqp://guest:guest@localhost/"


@dataclass(frozen=True, slots=True)
class Settings:
    """Runtime settings.

    ``from_env`` accepts an explicit mapping so configuration can be tested
    without mutating the process environment.
    """

    database_url: str = DEFAULT_DATABASE_URL
    rabbitmq_url: str = DEFAULT_RABBITMQ_URL

    @classmethod
    def from_env(cls, environ: Mapping[str, str] | None = None) -> "Settings":
        source = os.environ if environ is None else environ
        return cls(
            database_url=source.get("DATABASE_URL", DEFAULT_DATABASE_URL),
            rabbitmq_url=source.get("RABBITMQ_URL", DEFAULT_RABBITMQ_URL),
        )


settings = Settings.from_env()

# Keep simple constants for modules and deployments that consume configuration
# directly, while retaining the structured ``settings`` object for tests.
DATABASE_URL = settings.database_url
RABBITMQ_URL = settings.rabbitmq_url
