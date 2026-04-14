from __future__ import annotations

import asyncio
import time
from typing import Any

from fastapi import FastAPI

app = FastAPI(title="OpenToolplane Mock Provider")

state: dict[str, Any] = {
    "catalog_calls": 0,
    "orders_calls": 0,
    "reports_calls": 0,
    "last_order_payload": None,
    "events": [],
}


def record(event_type: str, payload: dict[str, Any]) -> None:
    state["events"].append(
        {
            "at": time.time(),
            "type": event_type,
            "payload": payload,
        }
    )


@app.post("/__admin/reset")
async def reset_state() -> dict[str, Any]:
    state["catalog_calls"] = 0
    state["orders_calls"] = 0
    state["reports_calls"] = 0
    state["last_order_payload"] = None
    state["events"] = []
    return {"ok": True}


@app.get("/__admin/stats")
async def get_stats() -> dict[str, Any]:
    return {
        "catalog_calls": state["catalog_calls"],
        "orders_calls": state["orders_calls"],
        "reports_calls": state["reports_calls"],
        "last_order_payload": state["last_order_payload"],
        "events": state["events"],
    }


@app.get("/catalog/items/{item_id}")
async def get_item(item_id: str):
    state["catalog_calls"] += 1
    call_number = state["catalog_calls"]
    payload = {
        "item_id": item_id,
        "stock": 42,
        "source": "mock-provider",
        "served_by_call": call_number,
    }
    record("catalog.get_item", payload)
    return payload


@app.post("/orders")
async def create_order(payload: dict):
    state["orders_calls"] += 1
    state["last_order_payload"] = payload
    call_number = state["orders_calls"]
    response = {
        "order_id": f"ord-demo-{call_number:03d}",
        "received": payload,
        "served_by_call": call_number,
    }
    record("orders.create", response)
    return response


@app.get("/reports/daily")
async def get_daily_report():
    state["reports_calls"] += 1
    call_number = state["reports_calls"]
    await asyncio.sleep(2.0)
    response = {
        "report": "daily",
        "status": "ready",
        "served_by_call": call_number,
    }
    record("reports.daily", response)
    return response
