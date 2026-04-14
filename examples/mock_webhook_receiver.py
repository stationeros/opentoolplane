from __future__ import annotations

import time
from typing import Any

from fastapi import FastAPI, Request

app = FastAPI(title="OpenToolplane Mock Webhook Receiver")
received_events: list[dict[str, Any]] = []


@app.post("/__admin/reset")
async def reset_events() -> dict[str, Any]:
    received_events.clear()
    return {"ok": True}


@app.post("/callback")
async def receive_callback(request: Request):
    payload = await request.json()
    headers = dict(request.headers.items())
    received_events.append(
        {
            "received_at": time.time(),
            "headers": headers,
            "payload": payload,
        }
    )
    return {"accepted": True, "events_received": len(received_events)}


@app.get("/events")
async def list_events():
    return {"events": received_events}
