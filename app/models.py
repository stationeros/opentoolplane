from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, Field, HttpUrl, model_validator


class RetryPolicy(BaseModel):
    max_attempts: int = Field(default=3, ge=1, le=10)
    backoff_base_ms: int = Field(default=200, ge=0, le=60_000)
    max_backoff_ms: int = Field(default=3_000, ge=0, le=300_000)
    retry_on_status: list[int] = Field(
        default_factory=lambda: [408, 425, 429, 500, 502, 503, 504]
    )
    retry_on_exceptions: list[str] = Field(
        default_factory=lambda: ["timeout", "connect_error", "network_error"]
    )


class RateLimitPolicy(BaseModel):
    enabled: bool = False
    capacity: int = Field(default=20, ge=1)
    refill_per_second: float = Field(default=10.0, gt=0)
    wait_timeout_ms: int = Field(default=0, ge=0, le=300_000)


class ConcurrencyPolicy(BaseModel):
    max_in_flight: int = Field(default=10, ge=1)
    queue_timeout_ms: int = Field(default=0, ge=0, le=300_000)


class CircuitBreakerPolicy(BaseModel):
    enabled: bool = True
    failure_threshold: int = Field(default=5, ge=1, le=100)
    recovery_timeout_seconds: int = Field(default=30, ge=1, le=3_600)
    half_open_max_requests: int = Field(default=1, ge=1, le=10)


class CachePolicy(BaseModel):
    enabled: bool = False
    ttl_seconds: int = Field(default=60, ge=1, le=86_400)
    vary_by_headers: list[str] = Field(default_factory=list)


class CallbackConfig(BaseModel):
    url: HttpUrl
    secret: str | None = None
    headers: dict[str, str] = Field(default_factory=dict)
    max_attempts: int = Field(default=3, ge=1, le=10)
    backoff_base_ms: int = Field(default=500, ge=50, le=60_000)
    timeout_ms: int = Field(default=5_000, ge=100, le=300_000)


class HTTPRequestConfig(BaseModel):
    method: Literal["GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS"]
    url_template: str
    static_headers: dict[str, str] = Field(default_factory=dict)
    static_query: dict[str, str] = Field(default_factory=dict)


class ToolPolicy(BaseModel):
    timeout_ms: int = Field(default=10_000, ge=1, le=300_000)
    readonly: bool = False
    idempotent: bool = False
    allow_background: bool = True
    retry: RetryPolicy = Field(default_factory=RetryPolicy)
    rate_limit: RateLimitPolicy = Field(default_factory=RateLimitPolicy)
    concurrency: ConcurrencyPolicy = Field(default_factory=ConcurrencyPolicy)
    circuit_breaker: CircuitBreakerPolicy = Field(default_factory=CircuitBreakerPolicy)
    caching: CachePolicy = Field(default_factory=CachePolicy)

    @model_validator(mode="after")
    def validate_policy(self) -> "ToolPolicy":
        if self.readonly and not self.idempotent:
            self.idempotent = True
        if self.caching.enabled and not self.readonly:
            raise ValueError("Caching can only be enabled for readonly tools")
        return self


class ToolDefinition(BaseModel):
    name: str = Field(pattern=r"^[a-zA-Z0-9_.:-]+$")
    description: str = ""
    request: HTTPRequestConfig
    policy: ToolPolicy = Field(default_factory=ToolPolicy)
    input_schema: dict[str, Any] = Field(default_factory=dict)
    tags: list[str] = Field(default_factory=list)
    allowed_tenants: list[str] = Field(default_factory=list)


class InvocationRequest(BaseModel):
    url_params: dict[str, Any] = Field(default_factory=dict)
    query: dict[str, Any] = Field(default_factory=dict)
    headers: dict[str, str] = Field(default_factory=dict)
    body: Any = None
    idempotency_key: str | None = None
    async_mode: bool = False
    cache_bypass: bool = False
    callback: CallbackConfig | None = None
    metadata: dict[str, str] = Field(default_factory=dict)


class InvocationResult(BaseModel):
    status: Literal["completed", "accepted", "failed"]
    tool_name: str
    tenant_id: str | None = None
    http_status: int | None = None
    headers: dict[str, str] = Field(default_factory=dict)
    body: Any = None
    cache_hit: bool = False
    idempotent_replay: bool = False
    job_id: str | None = None
    duration_ms: int | None = None
    trace_id: str | None = None
    error: str | None = None


class JobStatus(BaseModel):
    job_id: str
    status: Literal["queued", "running", "completed", "failed"]
    tool_name: str
    tenant_id: str | None = None
    created_at: float
    updated_at: float
    callback: CallbackConfig | None = None
    result: InvocationResult | None = None
    error: str | None = None


class WebhookDeliveryStatus(BaseModel):
    delivery_id: str
    job_id: str
    tenant_id: str | None = None
    target_url: str
    status: Literal["pending", "delivering", "completed", "retry_scheduled", "dead_letter"]
    attempt_count: int
    max_attempts: int
    next_attempt_at: float
    timeout_ms: int
    created_at: float
    updated_at: float
    response_status: int | None = None
    last_error: str | None = None


class AuditEvent(BaseModel):
    event_id: str
    timestamp: float
    actor: str
    tenant_id: str | None = None
    action: str
    resource_type: str
    resource_id: str
    outcome: Literal["success", "failed", "accepted"]
    metadata: dict[str, Any] = Field(default_factory=dict)


class TenantQuotaPolicy(BaseModel):
    enabled: bool = True
    requests_per_minute: int = Field(default=120, ge=1, le=1_000_000)
    max_concurrent_requests: int = Field(default=20, ge=1, le=10_000)
    max_background_jobs: int = Field(default=100, ge=1, le=1_000_000)


class APIKeyConfig(BaseModel):
    key_id: str
    value: str
    scopes: list[Literal["admin", "invoke"]] = Field(default_factory=list)
    tenant_id: str | None = None


class OpenAPIImportRequest(BaseModel):
    spec: dict[str, Any]
    default_policy: ToolPolicy | None = None
    server_url_override: str | None = None


class RegistrySnapshot(BaseModel):
    tools: list[ToolDefinition]
