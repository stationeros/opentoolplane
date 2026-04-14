from __future__ import annotations

from contextlib import asynccontextmanager
from typing import Any

from fastapi import Depends, FastAPI, HTTPException, Query
from fastapi.responses import JSONResponse
from prometheus_client import make_asgi_app

from app.auth import AuthContext, Authenticator
from app.coordination import PolicyRuntime
from app.errors import EngineError
from app.executor import ExecutionEngine
from app.models import InvocationRequest, OpenAPIImportRequest, RegistrySnapshot, ToolDefinition
from app.openapi_importer import tools_from_openapi
from app.registry import ToolRegistry
from app.settings import Settings
from app.storage import SQLStore
from app.transport import DownstreamTransport, HttpxTransport


@asynccontextmanager
async def lifespan(app: FastAPI):
    await app.state.engine.start()
    yield
    await app.state.engine.shutdown()


def create_app(
    settings: Settings | None = None,
    *,
    transport: DownstreamTransport | None = None,
    runtime: PolicyRuntime | None = None,
) -> FastAPI:
    settings = settings or Settings.from_env()
    store = SQLStore(settings.database_url)
    registry = ToolRegistry(store=store)
    if settings.policy_file:
        registry.load_yaml_file(settings.policy_file)
    engine_runtime = runtime or PolicyRuntime(store=store, namespace=settings.service_name)
    engine = ExecutionEngine(
        registry=registry,
        store=store,
        transport=transport or HttpxTransport(),
        settings=settings,
        runtime=engine_runtime,
        worker_count=settings.background_workers,
    )
    authenticator = Authenticator(settings)

    app = FastAPI(title="OpenToolplane", version="0.3.0", lifespan=lifespan)
    if settings.enable_metrics:
        app.mount("/metrics", make_asgi_app())
    app.state.settings = settings
    app.state.registry = registry
    app.state.store = store
    app.state.engine = engine
    app.state.authenticator = authenticator

    @app.exception_handler(EngineError)
    async def handle_engine_error(_: Any, exc: EngineError) -> JSONResponse:
        return JSONResponse(
            status_code=exc.status_code,
            content={"error": exc.message, "detail": exc.detail},
        )

    require_admin = authenticator.require(["admin"])
    require_user = authenticator.require(["invoke", "admin"])

    @app.get("/healthz")
    async def healthz() -> dict[str, Any]:
        return {
            "status": "ok",
            "version": app.version,
            "auth_required": settings.auth_required,
            "instance_id": settings.instance_id,
        }

    @app.get("/readyz")
    async def readyz() -> dict[str, Any]:
        database_ok = store.ping()
        coordination = await engine_runtime.ping()
        return {
            "status": "ok" if database_ok and coordination.get("status") == "ok" else "degraded",
            "database": "ok" if database_ok else "degraded",
            "coordination": coordination,
            "instance_id": settings.instance_id,
        }

    @app.get("/v1/tools", response_model=RegistrySnapshot)
    async def list_tools(auth: AuthContext = Depends(require_user)) -> RegistrySnapshot:
        return registry.snapshot(auth.tenant_id, is_admin=auth.is_admin)

    @app.post("/v1/tools", response_model=ToolDefinition)
    async def register_tool(tool: ToolDefinition, auth: AuthContext = Depends(require_admin)) -> ToolDefinition:
        registered = registry.register(tool)
        engine.record_audit(
            actor=auth.principal,
            tenant_id=auth.tenant_id,
            action="registry.register_tool",
            resource_type="tool",
            resource_id=registered.name,
            outcome="success",
            metadata={"allowed_tenants": registered.allowed_tenants, "tags": registered.tags},
        )
        return registered

    @app.post("/v1/tools/import/openapi", response_model=RegistrySnapshot)
    async def import_openapi(
        payload: OpenAPIImportRequest,
        auth: AuthContext = Depends(require_admin),
    ) -> RegistrySnapshot:
        imported = tools_from_openapi(payload.spec, payload.default_policy, payload.server_url_override)
        for tool in imported:
            registry.register(tool)
        engine.record_audit(
            actor=auth.principal,
            tenant_id=auth.tenant_id,
            action="registry.import_openapi",
            resource_type="registry",
            resource_id="openapi",
            outcome="success",
            metadata={"tool_count": len(imported)},
        )
        return registry.snapshot(auth.tenant_id, is_admin=auth.is_admin)

    @app.post("/v1/tools/{tool_name}:invoke")
    async def invoke_tool(
        tool_name: str,
        payload: InvocationRequest,
        auth: AuthContext = Depends(require_user),
    ):
        return await engine.invoke(tool_name, payload, auth)

    @app.get("/v1/jobs/{job_id}")
    async def get_job(job_id: str, auth: AuthContext = Depends(require_user)):
        job = engine.get_job(job_id, auth)
        if job is None:
            raise HTTPException(status_code=404, detail=f"Unknown job: {job_id}")
        return job

    @app.get("/v1/jobs/{job_id}/deliveries")
    async def get_job_deliveries(job_id: str, auth: AuthContext = Depends(require_user)):
        deliveries = engine.get_job_deliveries(job_id, auth)
        if deliveries is None:
            raise HTTPException(status_code=404, detail=f"Unknown job: {job_id}")
        return {"job_id": job_id, "deliveries": deliveries}

    @app.get("/v1/audit")
    async def list_audit_events(
        limit: int = Query(default=50, ge=1, le=500),
        tenant_id: str | None = Query(default=None),
        auth: AuthContext = Depends(require_admin),
    ):
        return {"events": store.list_audit_events(limit=limit, tenant_id=tenant_id)}

    return app


app = create_app()
