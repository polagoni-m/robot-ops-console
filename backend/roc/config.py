"""Runtime settings, read from ROC_* environment variables at construction time."""

from __future__ import annotations

import os
from dataclasses import asdict, dataclass, field
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]


def _env(name: str, default: str):
    return field(default_factory=lambda: os.environ.get(name, default))


@dataclass
class Settings:
    http_port: str = _env("ROC_HTTP_PORT", "17000")
    grpc_bind: str = _env("ROC_GRPC_BIND", "0.0.0.0:17051")
    jwt_secret: str = _env("ROC_JWT_SECRET", "dev-only-change-me")
    jwt_ttl_s: str = _env("ROC_JWT_TTL_S", "3600")
    confirm_ttl_s: str = _env("ROC_CONFIRM_TTL_S", "15")
    ack_timeout_s: str = _env("ROC_ACK_TIMEOUT_S", "3.0")
    ws_period_s: str = _env("ROC_WS_PERIOD_S", "0.05")
    heartbeat_timeout_s: str = _env("ROC_HEARTBEAT_TIMEOUT_S", "2.0")
    # "user:password:role,..." -- demo credentials for local use only
    users: str = _env("ROC_USERS", "operator:operator-pass:operator,viewer:viewer-pass:viewer")
    trace_file: str = _env("ROC_TRACE_FILE", str(REPO_ROOT / "traces" / "api.jsonl"))
    data_dir: str = _env("ROC_DATA_DIR", str(REPO_ROOT / "data"))
    web_dist: str = _env("ROC_WEB_DIST", "")
    enable_webrtc: str = _env("ROC_ENABLE_WEBRTC", "1")
    # empty: the console runs on its own, without the mission services
    nats_url: str = _env("ROC_NATS_URL", "")

    def __post_init__(self) -> None:
        self.http_port = int(self.http_port)
        self.jwt_ttl_s = int(self.jwt_ttl_s)
        self.confirm_ttl_s = float(self.confirm_ttl_s)
        self.ack_timeout_s = float(self.ack_timeout_s)
        self.ws_period_s = float(self.ws_period_s)
        self.heartbeat_timeout_s = float(self.heartbeat_timeout_s)
        self.enable_webrtc = str(self.enable_webrtc) in ("1", "true", "True")

    def public_dict(self) -> dict:
        d = asdict(self)
        d["jwt_secret"] = "***"
        d["users"] = [u.split(":")[0] + ":***:" + u.split(":")[-1] for u in self.users.split(",") if u]
        return d


def get_settings() -> Settings:
    return Settings()
