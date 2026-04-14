from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import tempfile
import time
from collections import defaultdict
from typing import Any

from fastapi.testclient import TestClient

from app.main import create_app
from app.models import APIKeyConfig, TenantQuotaPolicy
from app.settings import Settings
from app.transport import DownstreamTransport, TransportResponse


class MockTransport(DownstreamTransport):
    def __init__(self) -> None:
        self.responses: dict[tuple[str, str], list[TransportResponse]] = defaultdict(list)
        self.calls: dict[tuple[str, str], int] = defaultdict(int)
        self.delays: dict[tuple[str, str], float] = {}
        self.history: list[dict[str, Any]] = []

    def add_json(
        self,
        method: str,
        url: str,
        *,
        status_code: int = 200,
        body: Any = None,
        headers: dict[str, str] | None = None,
        delay_ms: int = 0,
    ) -> None:
        self.responses[(method.upper(), url)].append(
            TransportResponse(
                status_code=status_code,
                headers=headers or {"content-type": "application/json"},
                body={} if body is None else body,
            )
        )
        if delay_ms:
            self.delays[(method.upper(), url)] = delay_ms / 1000

    async def request(
        self,
        method: str,
        url: str,
        *,
        headers: dict[str, str],
        params: dict[str, Any],
        json_body: Any,
        timeout_ms: int,
    ) -> TransportResponse:
        _ = params, timeout_ms
        key = (method.upper(), url)
        self.calls[key] += 1
        self.history.append({"method": method.upper(), "url": url, "headers": headers, "json_body": json_body})
        delay = self.delays.get(key)
        if delay:
            await asyncio.sleep(delay)
        queue = self.responses[key]
        if not queue:
            return TransportResponse(status_code=404, headers={}, body={"error": "missing mock"})
        if len(queue) == 1:
            return queue[0]
        return queue.pop(0)

    async def aclose(self) -> None:
        return None


ADMIN_KEY = "otp-admin"
TENANT_A_KEY = "otp-tenant-a"
TENANT_B_KEY = "otp-tenant-b"


def make_database_url() -> str:
    tmp = tempfile.NamedTemporaryFile(suffix=".db", delete=False)
    tmp.close()
    return f"sqlite:///{tmp.name}"


def make_settings(
    *,
    database_url: str,
    tenant_a_max_background_jobs: int = 10,
    background_workers: int = 1,
    webhook_workers: int = 1,
    instance_id: str = "test-instance",
) -> Settings:
    return Settings(
        database_url=database_url,
        background_workers=background_workers,
        webhook_workers=webhook_workers,
        job_scan_interval_ms=25,
        webhook_scan_interval_ms=25,
        auth_required=True,
        enable_metrics=False,
        instance_id=instance_id,
        api_keys=[
            APIKeyConfig(key_id="admin", value=ADMIN_KEY, scopes=["admin"]),
            APIKeyConfig(key_id="tenant-a", value=TENANT_A_KEY, scopes=["invoke"], tenant_id="tenant-a"),
            APIKeyConfig(key_id="tenant-b", value=TENANT_B_KEY, scopes=["invoke"], tenant_id="tenant-b"),
        ],
        tenant_quotas={
            "tenant-a": TenantQuotaPolicy(
                requests_per_minute=600,
                max_concurrent_requests=10,
                max_background_jobs=tenant_a_max_background_jobs,
            ),
            "tenant-b": TenantQuotaPolicy(
                requests_per_minute=600,
                max_concurrent_requests=10,
                max_background_jobs=10,
            ),
        },
    )


def make_client(
    transport: MockTransport,
    *,
    settings: Settings
) -> TestClient:
    app = create_app(settings=settings, transport=transport)
    return TestClient(app)



def auth_headers(token: str) -> dict[str, str]:
    return {"x-api-key": token}



def register_shared_tool(client: TestClient, name: str, **extra: Any) -> None:
    payload = {
        "name": name,
        "request": {"method": "GET", "url_template": "https://example.test/shared"},
        "policy": {"readonly": True},
    }
    payload.update(extra)
    response = client.post("/v1/tools", json=payload, headers=auth_headers(ADMIN_KEY))
    assert response.status_code == 200



def test_admin_registers_and_tenant_invokes_tool() -> None:
    transport = MockTransport()
    transport.add_json("GET", "https://example.test/customers/123", body={"customer_id": "123"})
    settings = make_settings(database_url=make_database_url())
    with make_client(transport, settings=settings) as client:
        tool = {
            "name": "customers.get",
            "description": "Fetch customer",
            "request": {"method": "GET", "url_template": "https://example.test/customers/{customer_id}"},
            "policy": {"readonly": True, "caching": {"enabled": False}},
            "allowed_tenants": ["tenant-a"],
        }
        register = client.post("/v1/tools", json=tool, headers=auth_headers(ADMIN_KEY))
        assert register.status_code == 200

        response = client.post(
            "/v1/tools/customers.get:invoke",
            json={"url_params": {"customer_id": "123"}},
            headers=auth_headers(TENANT_A_KEY),
        )
        assert response.status_code == 200
        payload = response.json()
        assert payload["http_status"] == 200
        assert payload["body"]["customer_id"] == "123"
        assert payload["tenant_id"] == "tenant-a"



def test_tool_visibility_is_tenant_scoped() -> None:
    transport = MockTransport()
    settings = make_settings(database_url=make_database_url())
    with make_client(transport, settings=settings) as client:
        register_shared_tool(client, "public.get")
        restricted = client.post(
            "/v1/tools",
            json={
                "name": "private.get",
                "request": {"method": "GET", "url_template": "https://example.test/private"},
                "policy": {"readonly": True},
                "allowed_tenants": ["tenant-a"],
            },
            headers=auth_headers(ADMIN_KEY),
        )
        assert restricted.status_code == 200

        tenant_a_tools = client.get("/v1/tools", headers=auth_headers(TENANT_A_KEY)).json()["tools"]
        tenant_b_tools = client.get("/v1/tools", headers=auth_headers(TENANT_B_KEY)).json()["tools"]

        assert {tool["name"] for tool in tenant_a_tools} == {"private.get", "public.get"}
        assert {tool["name"] for tool in tenant_b_tools} == {"public.get"}



def test_caching_reuses_first_response() -> None:
    transport = MockTransport()
    transport.add_json("GET", "https://example.test/catalog/items/abc", body={"version": 1})
    settings = make_settings(database_url=make_database_url())
    with make_client(transport, settings=settings) as client:
        client.post(
            "/v1/tools",
            json={
                "name": "catalog.get_item",
                "request": {"method": "GET", "url_template": "https://example.test/catalog/items/{item_id}"},
                "policy": {
                    "readonly": True,
                    "caching": {"enabled": True, "ttl_seconds": 300},
                },
            },
            headers=auth_headers(ADMIN_KEY),
        )
        first = client.post(
            "/v1/tools/catalog.get_item:invoke",
            json={"url_params": {"item_id": "abc"}},
            headers=auth_headers(TENANT_A_KEY),
        )
        second = client.post(
            "/v1/tools/catalog.get_item:invoke",
            json={"url_params": {"item_id": "abc"}},
            headers=auth_headers(TENANT_A_KEY),
        )
        assert first.status_code == 200
        assert second.status_code == 200
        assert second.json()["cache_hit"] is True
        assert transport.calls[("GET", "https://example.test/catalog/items/abc")] == 1



def test_idempotency_replays_successful_write() -> None:
    transport = MockTransport()
    transport.add_json("POST", "https://example.test/orders", status_code=201, body={"order_id": "o-1"})
    settings = make_settings(database_url=make_database_url())
    with make_client(transport, settings=settings) as client:
        client.post(
            "/v1/tools",
            json={
                "name": "orders.create",
                "request": {"method": "POST", "url_template": "https://example.test/orders"},
                "policy": {"idempotent": True},
            },
            headers=auth_headers(ADMIN_KEY),
        )
        payload = {
            "body": {"sku": "sku-1", "quantity": 1},
            "idempotency_key": "idem-123",
        }
        first = client.post("/v1/tools/orders.create:invoke", json=payload, headers=auth_headers(TENANT_A_KEY))
        second = client.post("/v1/tools/orders.create:invoke", json=payload, headers=auth_headers(TENANT_A_KEY))
        assert first.status_code == 200
        assert second.status_code == 200
        assert second.json()["idempotent_replay"] is True
        assert transport.calls[("POST", "https://example.test/orders")] == 1



def test_async_job_sends_signed_webhook() -> None:
    transport = MockTransport()
    transport.add_json("GET", "https://example.test/reports/daily", body={"state": "ready"})
    transport.add_json("POST", "https://hooks.test/callback", status_code=202, body={"accepted": True})
    settings = make_settings(database_url=make_database_url())
    with make_client(transport, settings=settings) as client:
        client.post(
            "/v1/tools",
            json={
                "name": "reports.daily",
                "request": {"method": "GET", "url_template": "https://example.test/reports/daily"},
                "policy": {"readonly": True},
            },
            headers=auth_headers(ADMIN_KEY),
        )
        invoke = client.post(
            "/v1/tools/reports.daily:invoke",
            json={
                "async_mode": True,
                "callback": {
                    "url": "https://hooks.test/callback",
                    "secret": "super-secret",
                    "headers": {"x-receiver": "demo"},
                },
            },
            headers=auth_headers(TENANT_A_KEY),
        )
        assert invoke.status_code == 200
        job_id = invoke.json()["job_id"]
        assert job_id

        completed = False
        for _ in range(60):
            status = client.get(f"/v1/jobs/{job_id}", headers=auth_headers(TENANT_A_KEY))
            assert status.status_code == 200
            payload = status.json()
            if payload["status"] == "completed":
                completed = True
                break
            time.sleep(0.05)
        assert completed is True

        delivery_payload = None
        for _ in range(60):
            deliveries = client.get(f"/v1/jobs/{job_id}/deliveries", headers=auth_headers(TENANT_A_KEY))
            assert deliveries.status_code == 200
            payload = deliveries.json()["deliveries"]
            if payload and payload[0]["status"] == "completed":
                delivery_payload = payload[0]
                break
            time.sleep(0.05)
        assert delivery_payload is not None

        callback_call = next(item for item in transport.history if item["url"] == "https://hooks.test/callback")
        body_bytes = json.dumps(callback_call["json_body"], sort_keys=True, separators=(",", ":")).encode()
        expected = hmac.new(b"super-secret", body_bytes, hashlib.sha256).hexdigest()
        assert callback_call["headers"]["x-opentoolplane-signature"] == f"sha256={expected}"
        assert callback_call["headers"]["x-receiver"] == "demo"
        assert callback_call["json_body"]["event_type"] == "job.completed"



def test_tenant_background_job_quota_is_enforced() -> None:
    transport = MockTransport()
    transport.add_json("GET", "https://example.test/reports/slow", body={"ok": True}, delay_ms=300)
    settings = make_settings(database_url=make_database_url(), tenant_a_max_background_jobs=1)
    with make_client(transport, settings=settings) as client:
        client.post(
            "/v1/tools",
            json={
                "name": "reports.slow",
                "request": {"method": "GET", "url_template": "https://example.test/reports/slow"},
                "policy": {"readonly": True},
            },
            headers=auth_headers(ADMIN_KEY),
        )
        first = client.post(
            "/v1/tools/reports.slow:invoke",
            json={"async_mode": True},
            headers=auth_headers(TENANT_A_KEY),
        )
        second = client.post(
            "/v1/tools/reports.slow:invoke",
            json={"async_mode": True},
            headers=auth_headers(TENANT_A_KEY),
        )
        assert first.status_code == 200
        assert second.status_code == 429
        assert "Background job quota exceeded" in second.text



def test_queue_survives_replica_restart_and_shared_registry() -> None:
    database_url = make_database_url()
    transport = MockTransport()
    transport.add_json("GET", "https://example.test/reports/persisted", body={"ready": True})

    settings1 = make_settings(database_url=database_url, background_workers=0, webhook_workers=0, instance_id="replica-a")
    with make_client(transport, settings=settings1) as client1:
        register = client1.post(
            "/v1/tools",
            json={
                "name": "reports.persisted",
                "request": {"method": "GET", "url_template": "https://example.test/reports/persisted"},
                "policy": {"readonly": True},
                "allowed_tenants": ["tenant-a"],
            },
            headers=auth_headers(ADMIN_KEY),
        )
        assert register.status_code == 200

        invoke = client1.post(
            "/v1/tools/reports.persisted:invoke",
            json={"async_mode": True},
            headers=auth_headers(TENANT_A_KEY),
        )
        assert invoke.status_code == 200
        job_id = invoke.json()["job_id"]

        queued = client1.get(f"/v1/jobs/{job_id}", headers=auth_headers(TENANT_A_KEY))
        assert queued.json()["status"] == "queued"

    settings2 = make_settings(database_url=database_url, background_workers=1, webhook_workers=0, instance_id="replica-b")
    with make_client(transport, settings=settings2) as client2:
        tools = client2.get("/v1/tools", headers=auth_headers(TENANT_A_KEY)).json()["tools"]
        assert {tool["name"] for tool in tools} == {"reports.persisted"}

        completed = False
        for _ in range(60):
            status = client2.get(f"/v1/jobs/{job_id}", headers=auth_headers(TENANT_A_KEY))
            assert status.status_code == 200
            payload = status.json()
            if payload["status"] == "completed":
                completed = True
                break
            time.sleep(0.05)
        assert completed is True
        assert transport.calls[("GET", "https://example.test/reports/persisted")] == 1



def test_database_backed_rate_limit_is_shared_across_replicas() -> None:
    database_url = make_database_url()
    transport = MockTransport()
    transport.add_json("GET", "https://example.test/limited", body={"ok": True})
    settings_a = make_settings(database_url=database_url, background_workers=0, webhook_workers=0, instance_id="replica-a")
    settings_b = make_settings(database_url=database_url, background_workers=0, webhook_workers=0, instance_id="replica-b")

    with make_client(transport, settings=settings_a) as client_a:
        client_a.post(
            "/v1/tools",
            json={
                "name": "shared.limit",
                "request": {"method": "GET", "url_template": "https://example.test/limited"},
                "policy": {
                    "readonly": True,
                    "rate_limit": {
                        "enabled": True,
                        "capacity": 1,
                        "refill_per_second": 0.001,
                        "wait_timeout_ms": 0,
                    },
                },
            },
            headers=auth_headers(ADMIN_KEY),
        )
        first = client_a.post("/v1/tools/shared.limit:invoke", json={}, headers=auth_headers(TENANT_A_KEY))
        assert first.status_code == 200

    with make_client(transport, settings=settings_b) as client_b:
        second = client_b.post("/v1/tools/shared.limit:invoke", json={}, headers=auth_headers(TENANT_A_KEY))
        assert second.status_code == 429
        assert "Rate limit exceeded" in second.text



def test_readyz_reports_database_and_coordination() -> None:
    transport = MockTransport()
    settings = make_settings(database_url=make_database_url(), background_workers=0, webhook_workers=0)
    with make_client(transport, settings=settings) as client:
        response = client.get("/readyz")
        assert response.status_code == 200
        payload = response.json()
        assert payload["database"] == "ok"
        assert payload["coordination"]["status"] == "ok"
