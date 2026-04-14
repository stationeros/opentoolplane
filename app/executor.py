from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import logging
import time
import uuid
from string import Formatter
from typing import Any

import httpx
from opentelemetry import trace

from app.auth import AuthContext
from app.coordination import ConcurrencyLease, PolicyRuntime
from app.errors import EngineError
from app.metrics import record_callback_delivery, record_invocation
from app.models import AuditEvent, InvocationRequest, InvocationResult, JobStatus, ToolDefinition
from app.registry import ToolRegistry
from app.settings import Settings
from app.storage import SQLStore, ClaimedJobRecord, WebhookDeliveryRecord
from app.transport import DownstreamTransport

logger = logging.getLogger(__name__)
tracer = trace.get_tracer("opentoolplane.executor")


class ExecutionEngine:
    def __init__(
        self,
        *,
        registry: ToolRegistry,
        store: SQLStore,
        transport: DownstreamTransport,
        settings: Settings,
        runtime: PolicyRuntime | None = None,
        worker_count: int = 2,
    ) -> None:
        self.registry = registry
        self.store = store
        self.transport = transport
        self.settings = settings
        self.runtime = runtime or PolicyRuntime()
        self.worker_count = worker_count
        self._worker_tasks: list[asyncio.Task[None]] = []
        self._webhook_tasks: list[asyncio.Task[None]] = []

    async def start(self) -> None:
        if not self._worker_tasks:
            for index in range(self.worker_count):
                task = asyncio.create_task(self._worker_loop(index), name=f"opentoolplane-worker-{index}")
                self._worker_tasks.append(task)
        if not self._webhook_tasks:
            for index in range(self.settings.webhook_workers):
                task = asyncio.create_task(
                    self._webhook_loop(index),
                    name=f"opentoolplane-webhook-{index}",
                )
                self._webhook_tasks.append(task)

    async def shutdown(self) -> None:
        for task in [*self._worker_tasks, *self._webhook_tasks]:
            task.cancel()
        for task in [*self._worker_tasks, *self._webhook_tasks]:
            try:
                await task
            except asyncio.CancelledError:
                pass
        self._worker_tasks.clear()
        self._webhook_tasks.clear()
        await self.transport.aclose()
        await self.runtime.aclose()
        self.store.dispose()

    async def invoke(self, tool_name: str, request: InvocationRequest, auth: AuthContext) -> InvocationResult:
        tool = self.registry.get(tool_name)
        if tool is None:
            raise EngineError(404, f"Unknown tool: {tool_name}")
        self._ensure_tool_access(tool, auth)

        if request.callback is not None and not request.async_mode:
            raise EngineError(400, "Callback delivery is only supported for async invocations")

        if request.async_mode:
            if not tool.policy.allow_background:
                raise EngineError(400, f"Tool {tool_name} does not allow background execution")
            if auth.tenant_id and not auth.is_admin:
                quota = self.settings.quota_for(auth.tenant_id)
                active_jobs = self.store.count_active_jobs_for_tenant(auth.tenant_id)
                if quota.enabled and active_jobs >= quota.max_background_jobs:
                    raise EngineError(429, f"Background job quota exceeded for tenant {auth.tenant_id}")
            job_id = str(uuid.uuid4())
            now = time.time()
            self.store.create_job(
                JobStatus(
                    job_id=job_id,
                    status="queued",
                    tool_name=tool_name,
                    tenant_id=auth.tenant_id,
                    created_at=now,
                    updated_at=now,
                    callback=request.callback,
                ),
                request,
                auth,
            )
            self._audit(
                actor=auth.principal,
                tenant_id=auth.tenant_id,
                action="invoke.accepted",
                resource_type="job",
                resource_id=job_id,
                outcome="accepted",
                metadata={"tool_name": tool_name, "async_mode": True},
            )
            record_invocation(tool_name=tool_name, tenant_id=auth.tenant_id, mode="async", outcome="accepted", duration_ms=None)
            return InvocationResult(status="accepted", tool_name=tool_name, tenant_id=auth.tenant_id, job_id=job_id)

        try:
            result = await self._execute_now(tool, request, auth)
            self._audit(
                actor=auth.principal,
                tenant_id=auth.tenant_id,
                action="invoke.completed",
                resource_type="tool",
                resource_id=tool_name,
                outcome="success",
                metadata={"http_status": result.http_status, "trace_id": result.trace_id},
            )
            record_invocation(
                tool_name=tool_name,
                tenant_id=auth.tenant_id,
                mode="sync",
                outcome="success",
                duration_ms=result.duration_ms,
            )
            return result
        except Exception as exc:
            self._audit(
                actor=auth.principal,
                tenant_id=auth.tenant_id,
                action="invoke.completed",
                resource_type="tool",
                resource_id=tool_name,
                outcome="failed",
                metadata={"error": str(exc)},
            )
            record_invocation(tool_name=tool_name, tenant_id=auth.tenant_id, mode="sync", outcome="failed", duration_ms=None)
            raise

    def get_job(self, job_id: str, auth: AuthContext) -> JobStatus | None:
        job = self.store.get_job(job_id)
        if job is None:
            return None
        if not auth.is_admin and job.tenant_id != auth.tenant_id:
            return None
        return job

    def get_job_deliveries(self, job_id: str, auth: AuthContext):
        job = self.get_job(job_id, auth)
        if job is None:
            return None
        return self.store.list_job_deliveries(job_id)

    async def _worker_loop(self, worker_index: int) -> None:
        worker_id = f"{self.settings.instance_id}-job-{worker_index}"
        while True:
            claimed_jobs = self.store.claim_jobs(
                limit=1,
                worker_id=worker_id,
                lease_seconds=self.settings.job_lease_seconds,
            )
            if not claimed_jobs:
                await asyncio.sleep(self.settings.job_scan_interval_ms / 1000)
                continue
            for claimed in claimed_jobs:
                await self._process_claimed_job(claimed, worker_id, worker_index)

    async def _process_claimed_job(self, claimed: ClaimedJobRecord, worker_id: str, worker_index: int) -> None:
        job = claimed.status
        try:
            tool = self.registry.get(job.tool_name)
            if tool is None:
                raise EngineError(404, f"Unknown tool: {job.tool_name}")
            result = await self._execute_now(tool, claimed.request, claimed.auth)
            updated_job = self.store.complete_job(job.job_id, worker_id=worker_id, result=result)
            self._audit(
                actor=claimed.auth.principal,
                tenant_id=claimed.auth.tenant_id,
                action="job.completed",
                resource_type="job",
                resource_id=job.job_id,
                outcome="success",
                metadata={"tool_name": job.tool_name, "http_status": result.http_status},
            )
            record_invocation(
                tool_name=job.tool_name,
                tenant_id=claimed.auth.tenant_id,
                mode="async",
                outcome="success",
                duration_ms=result.duration_ms,
            )
            if updated_job is not None and updated_job.callback is not None:
                self._schedule_job_callback(updated_job, event_type="job.completed")
            logger.info("worker=%s completed job_id=%s tool=%s", worker_index, job.job_id, job.tool_name)
        except Exception as exc:  # pragma: no cover - guardrail path
            updated_job = self.store.fail_job(job.job_id, worker_id=worker_id, error=str(exc))
            self._audit(
                actor=claimed.auth.principal,
                tenant_id=claimed.auth.tenant_id,
                action="job.completed",
                resource_type="job",
                resource_id=job.job_id,
                outcome="failed",
                metadata={"tool_name": job.tool_name, "error": str(exc)},
            )
            record_invocation(tool_name=job.tool_name, tenant_id=claimed.auth.tenant_id, mode="async", outcome="failed", duration_ms=None)
            if updated_job is not None and updated_job.callback is not None:
                self._schedule_job_callback(updated_job, event_type="job.failed")
            logger.exception("worker=%s failed job_id=%s tool=%s", worker_index, job.job_id, job.tool_name)

    async def _webhook_loop(self, worker_index: int) -> None:
        worker_id = f"{self.settings.instance_id}-webhook-{worker_index}"
        while True:
            due_deliveries = self.store.claim_due_deliveries(
                limit=10,
                worker_id=worker_id,
                lease_seconds=self.settings.delivery_lease_seconds,
            )
            if not due_deliveries:
                await asyncio.sleep(self.settings.webhook_scan_interval_ms / 1000)
                continue
            for delivery in due_deliveries:
                await self._deliver_callback(delivery, worker_id, worker_index)

    async def _deliver_callback(self, delivery: WebhookDeliveryRecord, worker_id: str, worker_index: int) -> None:
        payload_bytes = json.dumps(delivery.payload, sort_keys=True, separators=(",", ":")).encode()
        headers = {
            "content-type": "application/json",
            "x-opentoolplane-delivery-id": delivery.status.delivery_id,
            "x-opentoolplane-event": str(delivery.payload.get("event_type", "job.completed")),
            **delivery.headers,
        }
        if delivery.secret:
            signature = hmac.new(delivery.secret.encode(), payload_bytes, hashlib.sha256).hexdigest()
            headers["x-opentoolplane-signature"] = f"sha256={signature}"

        try:
            response = await self.transport.request(
                "POST",
                delivery.status.target_url,
                headers=headers,
                params={},
                json_body=delivery.payload,
                timeout_ms=delivery.status.timeout_ms,
            )
            if 200 <= response.status_code < 300:
                self.store.complete_delivery(
                    delivery.status.delivery_id,
                    worker_id=worker_id,
                    response_status=response.status_code,
                )
                self._audit(
                    actor="system",
                    tenant_id=delivery.status.tenant_id,
                    action="webhook.delivered",
                    resource_type="job",
                    resource_id=delivery.status.job_id,
                    outcome="success",
                    metadata={
                        "delivery_id": delivery.status.delivery_id,
                        "response_status": response.status_code,
                        "worker_index": worker_index,
                    },
                )
                record_callback_delivery(outcome="success")
                return
            last_error = f"non-2xx callback status {response.status_code}"
            await self._reschedule_or_dead_letter(
                delivery,
                worker_id,
                delivery.status.attempt_count,
                response.status_code,
                last_error,
            )
        except httpx.TimeoutException as exc:
            await self._reschedule_or_dead_letter(delivery, worker_id, delivery.status.attempt_count, None, f"timeout: {exc}")
        except httpx.HTTPError as exc:
            await self._reschedule_or_dead_letter(delivery, worker_id, delivery.status.attempt_count, None, f"http_error: {exc}")
        except Exception as exc:  # pragma: no cover - defensive path
            await self._reschedule_or_dead_letter(delivery, worker_id, delivery.status.attempt_count, None, f"unexpected_error: {exc}")

    async def _reschedule_or_dead_letter(
        self,
        delivery: WebhookDeliveryRecord,
        worker_id: str,
        attempt_count: int,
        response_status: int | None,
        last_error: str,
    ) -> None:
        if attempt_count >= delivery.status.max_attempts:
            self.store.dead_letter_delivery(
                delivery.status.delivery_id,
                worker_id=worker_id,
                response_status=response_status,
                last_error=last_error,
            )
            self._audit(
                actor="system",
                tenant_id=delivery.status.tenant_id,
                action="webhook.delivered",
                resource_type="job",
                resource_id=delivery.status.job_id,
                outcome="failed",
                metadata={
                    "delivery_id": delivery.status.delivery_id,
                    "response_status": response_status,
                    "last_error": last_error,
                    "final_state": "dead_letter",
                },
            )
            record_callback_delivery(outcome="dead_letter")
            return

        backoff_ms = self.runtime.compute_backoff_ms(500, 30_000, attempt_count)
        next_attempt_at = time.time() + (backoff_ms / 1000)
        self.store.retry_delivery(
            delivery.status.delivery_id,
            worker_id=worker_id,
            response_status=response_status,
            last_error=last_error,
            next_attempt_at=next_attempt_at,
        )
        self._audit(
            actor="system",
            tenant_id=delivery.status.tenant_id,
            action="webhook.delivered",
            resource_type="job",
            resource_id=delivery.status.job_id,
            outcome="failed",
            metadata={
                "delivery_id": delivery.status.delivery_id,
                "response_status": response_status,
                "last_error": last_error,
                "next_attempt_at": next_attempt_at,
            },
        )
        record_callback_delivery(outcome="retry_scheduled")

    def _schedule_job_callback(self, job: JobStatus, *, event_type: str) -> None:
        payload: dict[str, Any] = {
            "event_type": event_type,
            "job_id": job.job_id,
            "tool_name": job.tool_name,
            "tenant_id": job.tenant_id,
            "status": job.status,
            "created_at": job.created_at,
            "updated_at": job.updated_at,
        }
        if job.result is not None:
            payload["result"] = job.result.model_dump()
        if job.error is not None:
            payload["error"] = job.error
        delivery = self.store.create_delivery(job, payload)
        self._audit(
            actor="system",
            tenant_id=job.tenant_id,
            action="webhook.scheduled",
            resource_type="job",
            resource_id=job.job_id,
            outcome="accepted",
            metadata={"delivery_id": delivery.delivery_id, "target_url": delivery.target_url},
        )

    async def _execute_now(self, tool: ToolDefinition, request: InvocationRequest, auth: AuthContext) -> InvocationResult:
        start = time.perf_counter()
        runtime_state = self.runtime.get_state(tool)
        tenant_state = None
        tenant_quota = None
        lease_ms = self._execution_lease_ms(tool)

        if auth.tenant_id and not auth.is_admin:
            tenant_quota = self.settings.quota_for(auth.tenant_id)
            tenant_state = self.runtime.get_tenant_state(auth.tenant_id, tenant_quota)

        if tenant_state is not None and tenant_state.rate_limiter is not None:
            acquired = await tenant_state.rate_limiter.acquire(0)
            if not acquired:
                raise EngineError(429, f"Tenant request quota exceeded for tenant {auth.tenant_id}")

        if not await runtime_state.circuit_breaker.allow():
            raise EngineError(503, f"Circuit breaker is open for tool {tool.name}")

        if runtime_state.rate_limiter is not None:
            acquired = await runtime_state.rate_limiter.acquire(tool.policy.rate_limit.wait_timeout_ms)
            if not acquired:
                raise EngineError(429, f"Rate limit exceeded for tool {tool.name}")

        tenant_lease: ConcurrencyLease | None = None
        if tenant_state is not None and tenant_quota is not None and tenant_quota.enabled:
            tenant_lease = await tenant_state.concurrency.acquire(timeout_ms=1, lease_ms=lease_ms)
            if tenant_lease is None:
                raise EngineError(429, f"Tenant concurrency exceeded for tenant {auth.tenant_id}")

        tool_lease: ConcurrencyLease | None = None
        idempotency_owner = False
        try:
            tool_lease = await runtime_state.concurrency.acquire(
                timeout_ms=tool.policy.concurrency.queue_timeout_ms,
                lease_ms=lease_ms,
            )
            if tool_lease is None:
                raise EngineError(429, f"Concurrency limit exceeded for tool {tool.name}")

            url = self._render_url(tool.request.url_template, request.url_params)
            merged_query = {**tool.request.static_query, **request.query}
            merged_headers = {**tool.request.static_headers, **request.headers}
            request_hash = self._request_hash(tool.name, tool.request.method, url, merged_query, request.body)

            if request.idempotency_key and tool.policy.idempotent:
                reservation = self.store.reserve_idempotency(
                    key=request.idempotency_key,
                    tool_name=tool.name,
                    request_hash=request_hash,
                )
                if reservation.outcome == "conflict":
                    raise EngineError(409, f"Idempotency key conflict for tool {tool.name}")
                if reservation.outcome == "in_progress":
                    raise EngineError(409, f"Idempotent request is already in progress for tool {tool.name}")
                if reservation.outcome == "replay" and reservation.result is not None:
                    replay_result = reservation.result.model_copy(
                        update={"idempotent_replay": True, "tenant_id": auth.tenant_id}
                    )
                    return replay_result
                idempotency_owner = True

            if tool.policy.caching.enabled and tool.policy.readonly and not request.cache_bypass:
                cache_key = self._cache_key(
                    tool.name,
                    tool.request.method,
                    url,
                    merged_query,
                    merged_headers,
                    request.body,
                    tool.policy.caching.vary_by_headers,
                )
                cached = self.store.get_cache(cache_key)
                if cached is not None:
                    cached.cache_hit = True
                    cached.tenant_id = auth.tenant_id
                    return cached
            else:
                cache_key = None

            result = await self._run_transport_with_retries(tool, url, merged_headers, merged_query, request.body, auth)
            result.duration_ms = int((time.perf_counter() - start) * 1000)
            result.tenant_id = auth.tenant_id

            if result.http_status and 200 <= result.http_status < 300:
                await runtime_state.circuit_breaker.record_success()
                if cache_key is not None:
                    self.store.set_cache(cache_key, tool.name, result, tool.policy.caching.ttl_seconds)
            else:
                await runtime_state.circuit_breaker.record_failure()

            if request.idempotency_key and tool.policy.idempotent and idempotency_owner:
                self.store.fulfill_idempotency(request.idempotency_key, result)
            return result
        except Exception:
            await runtime_state.circuit_breaker.record_failure()
            if request.idempotency_key and tool.policy.idempotent and idempotency_owner:
                self.store.release_failed_idempotency(request.idempotency_key)
            raise
        finally:
            if tool_lease is not None:
                await tool_lease.release()
            if tenant_lease is not None:
                await tenant_lease.release()

    async def _run_transport_with_retries(
        self,
        tool: ToolDefinition,
        url: str,
        headers: dict[str, str],
        query: dict[str, Any],
        body: Any,
        auth: AuthContext,
    ) -> InvocationResult:
        retry = tool.policy.retry
        last_error: str | None = None
        with tracer.start_as_current_span("tool.invoke") as span:
            span.set_attribute("tool.name", tool.name)
            span.set_attribute("http.method", tool.request.method)
            span.set_attribute("url.full", url)
            span.set_attribute("tool.readonly", tool.policy.readonly)
            if auth.tenant_id:
                span.set_attribute("tenant.id", auth.tenant_id)
            span.set_attribute("actor.id", auth.principal)
            for attempt in range(1, retry.max_attempts + 1):
                span.set_attribute("tool.attempt", attempt)
                try:
                    response = await self.transport.request(
                        tool.request.method,
                        url,
                        headers=headers,
                        params=query,
                        json_body=body,
                        timeout_ms=tool.policy.timeout_ms,
                    )
                    trace_id = f"{span.get_span_context().trace_id:032x}" if span.get_span_context().trace_id else None
                    result = InvocationResult(
                        status="completed",
                        tool_name=tool.name,
                        tenant_id=auth.tenant_id,
                        http_status=response.status_code,
                        headers=response.headers,
                        body=response.body,
                        trace_id=trace_id,
                    )
                    if response.status_code not in retry.retry_on_status or attempt == retry.max_attempts:
                        return result
                    last_error = f"retryable status {response.status_code}"
                except httpx.TimeoutException as exc:
                    last_error = f"timeout: {exc}"
                    if "timeout" not in retry.retry_on_exceptions or attempt == retry.max_attempts:
                        raise EngineError(504, f"Downstream timeout for tool {tool.name}") from exc
                except httpx.ConnectError as exc:
                    last_error = f"connect_error: {exc}"
                    if "connect_error" not in retry.retry_on_exceptions or attempt == retry.max_attempts:
                        raise EngineError(502, f"Downstream connection error for tool {tool.name}") from exc
                except httpx.HTTPError as exc:
                    last_error = f"network_error: {exc}"
                    if "network_error" not in retry.retry_on_exceptions or attempt == retry.max_attempts:
                        raise EngineError(502, f"Downstream HTTP error for tool {tool.name}") from exc
                backoff_ms = self.runtime.compute_backoff_ms(
                    retry.backoff_base_ms, retry.max_backoff_ms, attempt
                )
                await asyncio.sleep(backoff_ms / 1000)

        raise EngineError(502, f"Downstream call failed for tool {tool.name}: {last_error}")

    def _ensure_tool_access(self, tool: ToolDefinition, auth: AuthContext) -> None:
        if auth.is_admin:
            return
        if tool.allowed_tenants and auth.tenant_id not in tool.allowed_tenants:
            raise EngineError(403, f"Tenant {auth.tenant_id} cannot access tool {tool.name}")

    def record_audit(
        self,
        *,
        actor: str,
        tenant_id: str | None,
        action: str,
        resource_type: str,
        resource_id: str,
        outcome: str,
        metadata: dict[str, Any],
    ) -> None:
        self._audit(
            actor=actor,
            tenant_id=tenant_id,
            action=action,
            resource_type=resource_type,
            resource_id=resource_id,
            outcome=outcome,
            metadata=metadata,
        )

    def _audit(
        self,
        *,
        actor: str,
        tenant_id: str | None,
        action: str,
        resource_type: str,
        resource_id: str,
        outcome: str,
        metadata: dict[str, Any],
    ) -> None:
        self.store.append_audit_event(
            AuditEvent(
                event_id=str(uuid.uuid4()),
                timestamp=time.time(),
                actor=actor,
                tenant_id=tenant_id,
                action=action,
                resource_type=resource_type,
                resource_id=resource_id,
                outcome=outcome,
                metadata=metadata,
            )
        )

    def _execution_lease_ms(self, tool: ToolDefinition) -> int:
        retry = tool.policy.retry
        backoff_budget = 0
        for attempt in range(1, retry.max_attempts):
            backoff_budget += min(retry.max_backoff_ms, retry.backoff_base_ms * (2 ** max(0, attempt - 1)))
        return int((tool.policy.timeout_ms * retry.max_attempts) + backoff_budget + 10_000)

    @staticmethod
    def _render_url(url_template: str, url_params: dict[str, Any]) -> str:
        required_params = {
            field_name
            for _, field_name, _, _ in Formatter().parse(url_template)
            if field_name is not None
        }
        missing = required_params.difference(url_params.keys())
        if missing:
            raise EngineError(400, f"Missing url params: {', '.join(sorted(missing))}")
        try:
            return url_template.format(**url_params)
        except KeyError as exc:
            raise EngineError(400, f"Missing url param: {exc}") from exc

    @staticmethod
    def _request_hash(tool_name: str, method: str, url: str, query: dict[str, Any], body: Any) -> str:
        material = {
            "tool": tool_name,
            "method": method,
            "url": url,
            "query": query,
            "body": body,
        }
        return hashlib.sha256(json.dumps(material, sort_keys=True, default=str).encode()).hexdigest()

    @staticmethod
    def _cache_key(
        tool_name: str,
        method: str,
        url: str,
        query: dict[str, Any],
        headers: dict[str, str],
        body: Any,
        vary_by_headers: list[str],
    ) -> str:
        selected_headers = {name: headers.get(name, "") for name in vary_by_headers}
        material = {
            "tool": tool_name,
            "method": method,
            "url": url,
            "query": query,
            "headers": selected_headers,
            "body": body,
        }
        return hashlib.sha256(json.dumps(material, sort_keys=True, default=str).encode()).hexdigest()
