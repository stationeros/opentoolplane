from __future__ import annotations

import json
import os
import socket
from pathlib import Path
from typing import Any

from pydantic import BaseModel, Field

from app.models import APIKeyConfig, TenantQuotaPolicy


class Settings(BaseModel):
    service_name: str = "opentoolplane"
    database_url: str = Field(default_factory=lambda: f"sqlite:///{Path('./opentoolplane.db').resolve()}")
    policy_file: str | None = os.getenv("OPENTOOLPLANE_POLICY_FILE")
    background_workers: int = 2
    webhook_workers: int = 1
    job_scan_interval_ms: int = 250
    webhook_scan_interval_ms: int = 250
    job_lease_seconds: int = 3600
    delivery_lease_seconds: int = 300
    default_timeout_ms: int = 10_000
    api_keys: list[APIKeyConfig] = Field(default_factory=list)
    default_tenant_quota: TenantQuotaPolicy = Field(default_factory=TenantQuotaPolicy)
    tenant_quotas: dict[str, TenantQuotaPolicy] = Field(default_factory=dict)
    auth_required: bool = False
    audit_log_limit: int = 200
    enable_metrics: bool = True
    instance_id: str = Field(default_factory=lambda: f"{socket.gethostname()}-{os.getpid()}")

    def quota_for(self, tenant_id: str | None) -> TenantQuotaPolicy:
        if tenant_id and tenant_id in self.tenant_quotas:
            return self.tenant_quotas[tenant_id]
        return self.default_tenant_quota

    @classmethod
    def from_env(cls) -> "Settings":
        api_keys = _parse_api_keys(os.getenv("OPENTOOLPLANE_API_KEYS"))
        default_quota = _parse_quota(os.getenv("OPENTOOLPLANE_DEFAULT_TENANT_QUOTA"))
        tenant_quotas = _parse_quota_map(os.getenv("OPENTOOLPLANE_TENANT_QUOTAS"))
        auth_required = os.getenv("OPENTOOLPLANE_AUTH_REQUIRED")
        if auth_required is None:
            auth_required_value = bool(api_keys)
        else:
            auth_required_value = auth_required.lower() in {"1", "true", "yes", "on"}

        database_url = os.getenv("OPENTOOLPLANE_DATABASE_URL")
        if not database_url:
            db_path = os.getenv("OPENTOOLPLANE_DB_PATH", str(Path("./opentoolplane.db").resolve()))
            database_url = f"sqlite:///{db_path}"

        return cls(
            service_name=os.getenv("OPENTOOLPLANE_SERVICE_NAME", "opentoolplane"),
            database_url=database_url,
            policy_file=os.getenv("OPENTOOLPLANE_POLICY_FILE"),
            background_workers=int(os.getenv("OPENTOOLPLANE_BACKGROUND_WORKERS", "2")),
            webhook_workers=int(os.getenv("OPENTOOLPLANE_WEBHOOK_WORKERS", "1")),
            job_scan_interval_ms=int(os.getenv("OPENTOOLPLANE_JOB_SCAN_INTERVAL_MS", "250")),
            webhook_scan_interval_ms=int(
                os.getenv("OPENTOOLPLANE_WEBHOOK_SCAN_INTERVAL_MS", "250")
            ),
            job_lease_seconds=int(os.getenv("OPENTOOLPLANE_JOB_LEASE_SECONDS", "3600")),
            delivery_lease_seconds=int(os.getenv("OPENTOOLPLANE_DELIVERY_LEASE_SECONDS", "300")),
            default_timeout_ms=int(os.getenv("OPENTOOLPLANE_DEFAULT_TIMEOUT_MS", "10000")),
            api_keys=api_keys,
            default_tenant_quota=default_quota,
            tenant_quotas=tenant_quotas,
            auth_required=auth_required_value,
            audit_log_limit=int(os.getenv("OPENTOOLPLANE_AUDIT_LOG_LIMIT", "200")),
            enable_metrics=os.getenv("OPENTOOLPLANE_ENABLE_METRICS", "true").lower() in {"1", "true", "yes", "on"},
            instance_id=os.getenv("OPENTOOLPLANE_INSTANCE_ID", f"{socket.gethostname()}-{os.getpid()}"),
        )


def _parse_json_blob(raw: str | None, *, default: Any) -> Any:
    if raw is None or raw.strip() == "":
        return default
    return json.loads(raw)


def _parse_api_keys(raw: str | None) -> list[APIKeyConfig]:
    payload = _parse_json_blob(raw, default=[])
    return [APIKeyConfig.model_validate(item) for item in payload]


def _parse_quota(raw: str | None) -> TenantQuotaPolicy:
    payload = _parse_json_blob(raw, default={})
    return TenantQuotaPolicy.model_validate(payload)


def _parse_quota_map(raw: str | None) -> dict[str, TenantQuotaPolicy]:
    payload = _parse_json_blob(raw, default={})
    return {tenant_id: TenantQuotaPolicy.model_validate(config) for tenant_id, config in payload.items()}
