from __future__ import annotations

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8")

    config_file: str = "config/tables.json"

    # Credentials — server/db names live in tables.json
    inbound_db_user: str
    inbound_db_password: str = Field(repr=False)
    outbound_db_user: str
    outbound_db_password: str = Field(repr=False)

    # Runtime overrides (tables.json app_settings are the source of truth)
    dry_run: bool = False
    retry_count: int = 2
    retry_delay_seconds: int = 180
    batch_size: int = 5000
    query_timeout_seconds: int = 600

    email_enabled: bool = True
    smtp_host: str = ""
    smtp_port: int = 587
    smtp_user: str = ""
    smtp_password: str = Field(default="", repr=False)
    email_from: str = ""
    email_to: str = ""  # comma-separated

    @field_validator("inbound_db_password", "outbound_db_password", mode="before")
    @classmethod
    def passwords_must_not_be_empty(cls, v: str) -> str:
        if not v:
            raise ValueError("DB password must not be empty")
        return v

    @property
    def email_recipients(self) -> list[str]:
        return [e.strip() for e in self.email_to.split(",") if e.strip()]
