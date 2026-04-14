from __future__ import annotations

from typing import Any

from app.models import HTTPRequestConfig, ToolDefinition, ToolPolicy


_HTTP_METHODS = {"get", "post", "put", "patch", "delete", "head", "options"}


def _slugify(path: str) -> str:
    slug = path.strip("/")
    if not slug:
        return "root"
    slug = slug.replace("/", ".").replace("{", "").replace("}", "")
    return slug


def tools_from_openapi(
    spec: dict[str, Any],
    default_policy: ToolPolicy | None,
    server_url_override: str | None,
) -> list[ToolDefinition]:
    servers = spec.get("servers", [])
    if server_url_override:
        server_url = server_url_override.rstrip("/")
    elif servers:
        server_url = str(servers[0].get("url", "")).rstrip("/")
    else:
        raise ValueError("OpenAPI spec must include servers[0].url or use server_url_override")

    created: list[ToolDefinition] = []
    for path, path_item in spec.get("paths", {}).items():
        if not isinstance(path_item, dict):
            continue
        for method, operation in path_item.items():
            if method not in _HTTP_METHODS or not isinstance(operation, dict):
                continue
            policy_payload = operation.get("x-agent-policy") or {}
            policy = default_policy.model_copy(deep=True) if default_policy else ToolPolicy()
            if policy_payload:
                policy = policy.model_copy(update=policy_payload, deep=True)
            name = operation.get("operationId") or f"{method}.{_slugify(path)}"
            description = operation.get("summary") or operation.get("description") or ""
            tool = ToolDefinition(
                name=name,
                description=description,
                request=HTTPRequestConfig(
                    method=method.upper(),
                    url_template=f"{server_url}{path}",
                    static_headers={},
                    static_query={},
                ),
                policy=policy,
                input_schema=operation.get("requestBody", {}),
                tags=operation.get("tags", []),
                allowed_tenants=operation.get("x-allowed-tenants", []),
            )
            created.append(tool)
    return created
