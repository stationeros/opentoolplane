from __future__ import annotations

from dataclasses import dataclass
from typing import Callable, Iterable

from fastapi import HTTPException, Request

from app.models import APIKeyConfig
from app.settings import Settings


@dataclass(frozen=True, slots=True)
class AuthContext:
    principal: str
    scopes: frozenset[str]
    tenant_id: str | None

    @property
    def is_admin(self) -> bool:
        return "admin" in self.scopes


class Authenticator:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self._by_value: dict[str, APIKeyConfig] = {item.value: item for item in settings.api_keys}

    def authenticate(self, request: Request) -> AuthContext:
        if not self.settings.auth_required and not self._by_value:
            return AuthContext(principal="local-dev", scopes=frozenset({"admin", "invoke"}), tenant_id="local")

        token = request.headers.get("x-api-key")
        if not token:
            raise HTTPException(status_code=401, detail="Missing x-api-key header")

        config = self._by_value.get(token)
        if config is None:
            raise HTTPException(status_code=401, detail="Invalid API key")

        return AuthContext(
            principal=config.key_id,
            scopes=frozenset(config.scopes),
            tenant_id=config.tenant_id,
        )

    def require(self, scopes: Iterable[str] | None = None) -> Callable[[Request], AuthContext]:
        needed = frozenset(scopes or [])

        def dependency(request: Request) -> AuthContext:
            context = self.authenticate(request)
            if needed and not context.scopes.intersection(needed):
                raise HTTPException(status_code=403, detail="Insufficient scope")
            return context

        return dependency
