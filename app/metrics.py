from __future__ import annotations

from prometheus_client import Counter, Histogram

INVOCATIONS_TOTAL = Counter(
    "opentoolplane_invocations_total",
    "Total tool invocations handled by OpenToolplane",
    ["tool", "tenant", "mode", "outcome"],
)

INVOCATION_DURATION_SECONDS = Histogram(
    "opentoolplane_invocation_duration_seconds",
    "Duration of tool invocations in seconds",
    ["tool", "tenant", "mode"],
)

CALLBACK_DELIVERIES_TOTAL = Counter(
    "opentoolplane_callback_deliveries_total",
    "Webhook callback delivery attempts by outcome",
    ["outcome"],
)


def _tenant_label(tenant_id: str | None) -> str:
    return tenant_id or "none"


def record_invocation(*, tool_name: str, tenant_id: str | None, mode: str, outcome: str, duration_ms: int | None) -> None:
    INVOCATIONS_TOTAL.labels(tool=tool_name, tenant=_tenant_label(tenant_id), mode=mode, outcome=outcome).inc()
    if duration_ms is not None:
        INVOCATION_DURATION_SECONDS.labels(
            tool=tool_name,
            tenant=_tenant_label(tenant_id),
            mode=mode,
        ).observe(duration_ms / 1000)


def record_callback_delivery(*, outcome: str) -> None:
    CALLBACK_DELIVERIES_TOTAL.labels(outcome=outcome).inc()
