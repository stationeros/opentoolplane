from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Protocol

import httpx


@dataclass(slots=True)
class TransportResponse:
    status_code: int
    headers: dict[str, str]
    body: Any


class DownstreamTransport(Protocol):
    async def request(
        self,
        method: str,
        url: str,
        *,
        headers: dict[str, str],
        params: dict[str, Any],
        json_body: Any,
        timeout_ms: int,
    ) -> TransportResponse: ...

    async def aclose(self) -> None: ...


class HttpxTransport:
    def __init__(self) -> None:
        self._client = httpx.AsyncClient(follow_redirects=True)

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
        response = await self._client.request(
            method,
            url,
            headers=headers,
            params=params,
            json=json_body,
            timeout=timeout_ms / 1000,
        )
        content_type = response.headers.get("content-type", "")
        if "application/json" in content_type:
            try:
                body: Any = response.json()
            except ValueError:
                body = response.text
        else:
            body = response.text
        return TransportResponse(
            status_code=response.status_code,
            headers=dict(response.headers.items()),
            body=body,
        )

    async def aclose(self) -> None:
        await self._client.aclose()
