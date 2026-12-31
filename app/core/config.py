import json
from typing import Any

from pydantic import model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    database_url: str
    groq_api_key: str = ""
    groq_model: str = "openai/gpt-oss-20b"  # Groq retires models; keep this configurable
    api_key: str = "sentinel-dev-key"
    cors_origins: Any = "http://localhost:3000"
    simulation_tick_seconds: int = 30
    # Serverless has no background loop: requests offer a tick, at most one per this many
    # seconds runs. The dashboard polls every 8 s.
    serverless_tick_seconds: float = 4.0
    auto_resolve_hours: int = 2  # stale incidents auto-resolve after this many hours
    # Event pipeline (optional). When on, every change also writes an event to the outbox
    # table; `python -m app.events.relay` publishes them to Kafka. Off on the serverless demo.
    events_enabled: bool = False
    # The relay and the projector need the broker. So does the API, to push live updates
    # the moment something changes; without an address it pushes on the simulation tick only.
    kafka_bootstrap_servers: str = ""
    kafka_topic: str = "sentinel.incidents"
    # Extra librdkafka settings for every client, as JSON: what a managed broker needs
    # ({"security.protocol": "SASL_SSL", "sasl.mechanism": "PLAIN", ...}).
    kafka_client_config: dict[str, str] = {}
    # Clerk — set CLERK_ISSUER to your Clerk frontend API URL, e.g.:
    # https://<your-clerk-subdomain>.clerk.accounts.dev
    clerk_issuer: str = ""
    # Abuse protection for the public demo
    rate_limit_enabled: bool = True
    incidents_per_hour_cap: int = (
        40  # global cap; every auto-typed incident calls the LLM
    )

    model_config = SettingsConfigDict(
        env_file=".env", env_file_encoding="utf-8", extra="ignore"
    )

    @model_validator(mode="after")
    def parse_and_fix(self) -> "Settings":
        # Fix postgres:// → postgresql://
        if isinstance(self.database_url, str) and self.database_url.startswith(
            "postgres://"
        ):
            self.database_url = self.database_url.replace(
                "postgres://", "postgresql://", 1
            )

        # Parse cors_origins into a proper list
        v = self.cors_origins
        if isinstance(v, list):
            pass
        elif isinstance(v, str):
            v = v.strip()
            if v.startswith("["):
                try:
                    v = json.loads(v)
                except json.JSONDecodeError:
                    v = [v]
            else:
                v = [o.strip() for o in v.split(",") if o.strip()]
            self.cors_origins = v
        return self


settings = Settings()
