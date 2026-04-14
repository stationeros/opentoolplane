from __future__ import annotations

from pathlib import Path

import yaml

from app.models import RegistrySnapshot, ToolDefinition
from app.storage import SQLStore


class ToolRegistry:
    def __init__(self, store: SQLStore | None = None) -> None:
        self._tools: dict[str, ToolDefinition] = {}
        self._store = store
        if self._store is not None:
            self._refresh_from_store()

    def register(self, tool: ToolDefinition) -> ToolDefinition:
        self._tools[tool.name] = tool
        if self._store is not None:
            self._store.upsert_tool_definition(tool)
        return tool

    def get(self, name: str) -> ToolDefinition | None:
        if self._store is not None:
            stored = self._store.get_tool_definition(name)
            if stored is not None:
                self._tools[name] = stored
                return stored
        return self._tools.get(name)

    def list(self) -> list[ToolDefinition]:
        if self._store is not None:
            self._refresh_from_store()
        return [self._tools[name] for name in sorted(self._tools)]

    def list_for_tenant(self, tenant_id: str | None, *, is_admin: bool = False) -> list[ToolDefinition]:
        if is_admin:
            return self.list()
        visible: list[ToolDefinition] = []
        for tool in self.list():
            if not tool.allowed_tenants or tenant_id in tool.allowed_tenants:
                visible.append(tool)
        return visible

    def snapshot(self, tenant_id: str | None = None, *, is_admin: bool = False) -> RegistrySnapshot:
        return RegistrySnapshot(tools=self.list_for_tenant(tenant_id, is_admin=is_admin))

    def load_yaml_file(self, path: str) -> list[ToolDefinition]:
        document = yaml.safe_load(Path(path).read_text())
        tools_raw = document.get("tools", [])
        loaded: list[ToolDefinition] = []
        for item in tools_raw:
            loaded.append(self.register(ToolDefinition.model_validate(item)))
        return loaded

    def _refresh_from_store(self) -> None:
        if self._store is None:
            return
        tools = self._store.list_tool_definitions()
        self._tools = {tool.name: tool for tool in tools}
