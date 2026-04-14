from __future__ import annotations

import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Any

BASE_URL = os.environ.get("OPENTOOLPLANE_BASE_URL", "http://localhost:8080")
PROVIDER_URL = os.environ.get("OPENTOOLPLANE_PROVIDER_URL", "http://localhost:8090")
WEBHOOK_URL = os.environ.get("OPENTOOLPLANE_WEBHOOK_URL", "http://localhost:8091")
TENANT_KEY = os.environ.get("OPENTOOLPLANE_INVOKE_KEY", "otp-tenant-a-local")


class DemoError(RuntimeError):
    pass


def request_json(
    method: str,
    url: str,
    *,
    body: dict[str, Any] | None = None,
    headers: dict[str, str] | None = None,
    timeout: float = 10.0,
) -> tuple[int, dict[str, Any]]:
    encoded = None
    merged_headers = {"accept": "application/json"}
    if headers:
        merged_headers.update(headers)
    if body is not None:
        encoded = json.dumps(body).encode("utf-8")
        merged_headers["content-type"] = "application/json"
    req = urllib.request.Request(url=url, data=encoded, method=method.upper(), headers=merged_headers)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as response:
            payload = response.read().decode("utf-8")
            return response.status, json.loads(payload) if payload else {}
    except urllib.error.HTTPError as exc:
        payload = exc.read().decode("utf-8")
        data = json.loads(payload) if payload else {}
        raise DemoError(f"{method} {url} failed with {exc.code}: {data}") from exc
    except urllib.error.URLError as exc:
        raise DemoError(f"Could not reach {url}: {exc}") from exc



def post_json(url: str, body: dict[str, Any], *, headers: dict[str, str] | None = None) -> dict[str, Any]:
    _, payload = request_json("POST", url, body=body, headers=headers)
    return payload



def get_json(url: str, *, headers: dict[str, str] | None = None) -> dict[str, Any]:
    _, payload = request_json("GET", url, headers=headers)
    return payload



def headline(title: str) -> None:
    print(f"\n=== {title} ===")



def pretty(label: str, payload: Any) -> None:
    print(f"{label}: {json.dumps(payload, indent=2, sort_keys=True)}")



def require(condition: bool, message: str) -> None:
    if not condition:
        raise DemoError(message)



def reset_demo_state() -> None:
    post_json(f"{PROVIDER_URL}/__admin/reset", {})
    post_json(f"{WEBHOOK_URL}/__admin/reset", {})



def wait_for_job(job_id: str, timeout_seconds: float = 10.0) -> dict[str, Any]:
    deadline = time.time() + timeout_seconds
    headers = {"x-api-key": TENANT_KEY}
    last_payload: dict[str, Any] | None = None
    while time.time() < deadline:
        payload = get_json(f"{BASE_URL}/v1/jobs/{job_id}", headers=headers)
        last_payload = payload
        if payload["status"] in {"completed", "failed"}:
            return payload
        time.sleep(0.25)
    raise DemoError(f"Job {job_id} did not finish in time. Last payload: {last_payload}")



def main() -> int:
    headers = {"x-api-key": TENANT_KEY}

    print("OpenToolplane mental model demo")
    print("This demo shows three production concerns moving out of the agent and into the control plane.")
    print(f"- OpenToolplane: {BASE_URL}")
    print(f"- Mock provider:  {PROVIDER_URL}")
    print(f"- Webhook sink:   {WEBHOOK_URL}")

    reset_demo_state()

    headline("1) The agent sees tools, not raw APIs")
    tools = get_json(f"{BASE_URL}/v1/tools", headers=headers)
    pretty("Visible tools", [tool["name"] for tool in tools["tools"]])

    headline("2) Read calls are cached, so downstream APIs are not hit twice")
    first_read = post_json(
        f"{BASE_URL}/v1/tools/catalog.get_item:invoke",
        {"url_params": {"item_id": "sku-123"}},
        headers=headers,
    )
    second_read = post_json(
        f"{BASE_URL}/v1/tools/catalog.get_item:invoke",
        {"url_params": {"item_id": "sku-123"}},
        headers=headers,
    )
    provider_stats = get_json(f"{PROVIDER_URL}/__admin/stats")
    pretty("First read", first_read)
    pretty("Second read", second_read)
    print(f"Provider catalog_calls: {provider_stats['catalog_calls']}")
    require(second_read["cache_hit"] is True, "Expected second read to come from cache")
    require(provider_stats["catalog_calls"] == 1, "Expected provider to receive only one catalog request")

    headline("3) Write calls are idempotent, so retries do not duplicate side effects")
    order_payload = {
        "body": {"sku": "sku-123", "quantity": 1},
        "idempotency_key": "demo-order-123",
    }
    first_write = post_json(
        f"{BASE_URL}/v1/tools/orders.create:invoke",
        order_payload,
        headers=headers,
    )
    second_write = post_json(
        f"{BASE_URL}/v1/tools/orders.create:invoke",
        order_payload,
        headers=headers,
    )
    provider_stats = get_json(f"{PROVIDER_URL}/__admin/stats")
    pretty("First write", first_write)
    pretty("Second write", second_write)
    print(f"Provider orders_calls: {provider_stats['orders_calls']}")
    require(second_write["idempotent_replay"] is True, "Expected second write to replay the first result")
    require(provider_stats["orders_calls"] == 1, "Expected provider to receive only one order create request")

    headline("4) Slow work runs in the background and returns via webhook")
    async_response = post_json(
        f"{BASE_URL}/v1/tools/reports.daily:invoke",
        {
            "async_mode": True,
            "callback": {
                "url": f"{WEBHOOK_URL}/callback",
                "secret": "demo-secret",
                "headers": {"x-receiver": "demo"},
            },
        },
        headers=headers,
    )
    pretty("Async invoke response", async_response)
    require(async_response["status"] == "accepted", "Expected async invoke to be accepted")
    job_id = async_response["job_id"]
    require(job_id is not None, "Expected accepted response to include a job_id")
    completed_job = wait_for_job(job_id)
    deliveries = get_json(f"{BASE_URL}/v1/jobs/{job_id}/deliveries", headers=headers)
    webhook_events = get_json(f"{WEBHOOK_URL}/events")
    pretty("Completed job", completed_job)
    pretty("Webhook deliveries", deliveries)
    pretty("Webhook events", webhook_events)
    require(completed_job["status"] == "completed", "Expected async job to complete")
    require(len(webhook_events["events"]) == 1, "Expected exactly one webhook event")

    headline("5) Audit makes the control plane visible")
    audit = get_json(f"{BASE_URL}/v1/audit?limit=10", headers={"x-api-key": os.environ.get("OPENTOOLPLANE_ADMIN_KEY", "otp-admin-local")})
    summary = [f"{event['action']} -> {event['outcome']}" for event in audit["events"][:5]]
    pretty("Recent audit events", summary)

    headline("What this should make clear")
    print("- Agents choose the tool and input.")
    print("- OpenToolplane enforces cache, idempotency, async execution, webhooks, and audit.")
    print("- Downstream APIs stay protected even when agent workflows get noisy.")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except DemoError as exc:
        print(f"\nDEMO FAILED: {exc}", file=sys.stderr)
        raise SystemExit(1)
