"""Settings shared by the event services. Secrets come from the environment and have no defaults."""

from __future__ import annotations

import os
from dataclasses import dataclass, field

DEV_SECRETS = {"", "dev-only-change-me", "change-me"}
MIN_SECRET_LEN = 32

# How long a consumer remembers an event id (its inbox rows). It has to outlive every way an old copy can
# come back: broker redelivery (stream max age) followed by a dead-letter replay (dead-letter max age).
# topology.check_dedupe_windows() enforces the inequality at start-up and in the tests.
DAY_S = 86_400
TELEMETRY_INBOX_S = 3 * DAY_S
DEFAULT_INBOX_S = 45 * DAY_S

# A reading older than this is refused at ingest, so a client cannot resend one after its id was forgotten.
MAX_READING_AGE_S = 1 * DAY_S
MAX_CLOCK_SKEW_S = 300


class ConfigError(RuntimeError):
    pass


def _env(name: str, default: str = ""):
    return field(default_factory=lambda: os.environ.get(name, default))


@dataclass
class EventSettings:
    http_port: int = _env("ROC_HTTP_PORT", "18000")
    jwt_secret: str = _env("ROC_JWT_SECRET")
    jwt_ttl_s: int = _env("ROC_JWT_TTL_S", "3600")
    nats_url: str = _env("ROC_NATS_URL", "nats://127.0.0.1:14222")
    # readings go through their own server, see topology.py; empty means the same one
    nats_telemetry_url: str = _env("ROC_NATS_TELEMETRY_URL")
    nats_user: str = _env("ROC_NATS_USER")
    nats_password: str = _env("ROC_NATS_PASSWORD")
    pg_dsn: str = _env("ROC_PG_DSN")
    trace_file: str = _env("ROC_TRACE_FILE")
    log_level: str = _env("ROC_LOG_LEVEL", "INFO")
    # ingest
    max_inflight: int = _env("ROC_MAX_INFLIGHT", "2000")
    publish_timeout_s: float = _env("ROC_PUBLISH_TIMEOUT_S", "2.0")
    # consumers
    fetch_batch: int = _env("ROC_FETCH_BATCH", "64")
    max_attempts: int = _env("ROC_MAX_ATTEMPTS", "5")
    backoff_base_s: float = _env("ROC_BACKOFF_BASE_S", "0.2")
    backoff_max_s: float = _env("ROC_BACKOFF_MAX_S", "10")
    delivery_cap: int = _env("ROC_DELIVERY_CAP", "50")
    gap_blocked_s: float = _env("ROC_GAP_BLOCKED_S", "10")
    gap_skip_s: float = _env("ROC_GAP_SKIP_S", "900")
    # outbox
    outbox_batch: int = _env("ROC_OUTBOX_BATCH", "200")
    outbox_poll_s: float = _env("ROC_OUTBOX_POLL_S", "0.5")
    outbox_limit: int = _env("ROC_OUTBOX_LIMIT", "20000")

    def __post_init__(self) -> None:
        for name, f in self.__dataclass_fields__.items():
            if f.type in ("int", "float"):
                setattr(self, name, {"int": int, "float": float}[f.type](getattr(self, name)))

    def require_secret(self) -> None:
        """Refuse to start with a missing, well-known or short signing key."""
        if self.jwt_secret in DEV_SECRETS or len(self.jwt_secret) < MIN_SECRET_LEN:
            raise ConfigError(f"ROC_JWT_SECRET must be set to a private value of at least {MIN_SECRET_LEN} characters")
