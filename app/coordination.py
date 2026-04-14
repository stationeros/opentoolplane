from __future__ import annotations

import asyncio
import random
import time
import uuid
from dataclasses import dataclass
from typing import Protocol

from app.models import CircuitBreakerPolicy, RateLimitPolicy, TenantQuotaPolicy, ToolDefinition
from app.storage import SQLStore


class RateLimiter(Protocol):
    async def acquire(self, wait_timeout_ms: int) -> bool: ...


class ConcurrencyLease(Protocol):
    async def release(self) -> None: ...


class ConcurrencyLimiter(Protocol):
    async def acquire(self, timeout_ms: int, lease_ms: int) -> ConcurrencyLease | None: ...


class CircuitBreaker:
    async def allow(self) -> bool:
        raise NotImplementedError

    async def record_success(self) -> None:
        raise NotImplementedError

    async def record_failure(self) -> None:
        raise NotImplementedError


class InMemoryTokenBucket:
    def __init__(self, capacity: int, refill_per_second: float) -> None:
        self.capacity = float(capacity)
        self.tokens = float(capacity)
        self.refill_per_second = refill_per_second
        self.updated_at = time.monotonic()
        self._lock = asyncio.Lock()

    def _refill(self) -> None:
        now = time.monotonic()
        elapsed = now - self.updated_at
        if elapsed <= 0:
            return
        self.tokens = min(self.capacity, self.tokens + elapsed * self.refill_per_second)
        self.updated_at = now

    async def acquire(self, wait_timeout_ms: int) -> bool:
        deadline = time.monotonic() + (wait_timeout_ms / 1000)
        while True:
            async with self._lock:
                self._refill()
                if self.tokens >= 1:
                    self.tokens -= 1
                    return True
            if wait_timeout_ms == 0 or time.monotonic() >= deadline:
                return False
            await asyncio.sleep(0.02)


class DatabaseTokenBucket:
    def __init__(self, store: SQLStore, bucket_key: str, capacity: int, refill_per_second: float) -> None:
        self._store = store
        self._bucket_key = bucket_key
        self._capacity = capacity
        self._refill_per_second = refill_per_second

    async def acquire(self, wait_timeout_ms: int) -> bool:
        deadline = time.monotonic() + (wait_timeout_ms / 1000)
        while True:
            if self._store.acquire_rate_limit_token(
                self._bucket_key,
                capacity=self._capacity,
                refill_per_second=self._refill_per_second,
            ):
                return True
            if wait_timeout_ms == 0 or time.monotonic() >= deadline:
                return False
            await asyncio.sleep(0.02)


class InMemoryConcurrencyLease:
    def __init__(self, semaphore: asyncio.Semaphore) -> None:
        self._semaphore = semaphore
        self._released = False

    async def release(self) -> None:
        if not self._released:
            self._semaphore.release()
            self._released = True


class InMemoryConcurrencyLimiter:
    def __init__(self, max_in_flight: int) -> None:
        self._semaphore = asyncio.Semaphore(max_in_flight)

    async def acquire(self, timeout_ms: int, lease_ms: int) -> InMemoryConcurrencyLease | None:
        _ = lease_ms
        timeout_seconds = timeout_ms / 1000 if timeout_ms > 0 else 0.001
        try:
            await asyncio.wait_for(self._semaphore.acquire(), timeout=max(timeout_seconds, 0.001))
            return InMemoryConcurrencyLease(self._semaphore)
        except TimeoutError:
            return None


class DatabaseConcurrencyLease:
    def __init__(self, store: SQLStore, resource_key: str, lease_id: str) -> None:
        self._store = store
        self._resource_key = resource_key
        self._lease_id = lease_id
        self._released = False

    async def release(self) -> None:
        if self._released:
            return
        self._released = True
        self._store.release_concurrency_slot(self._resource_key, self._lease_id)


class DatabaseConcurrencyLimiter:
    def __init__(self, store: SQLStore, resource_key: str, limit: int) -> None:
        self._store = store
        self._resource_key = resource_key
        self._limit = limit

    async def acquire(self, timeout_ms: int, lease_ms: int) -> DatabaseConcurrencyLease | None:
        deadline = time.monotonic() + (timeout_ms / 1000)
        lease_id = str(uuid.uuid4())
        while True:
            if self._store.acquire_concurrency_slot(
                self._resource_key,
                limit=self._limit,
                lease_id=lease_id,
                lease_ms=lease_ms,
            ):
                return DatabaseConcurrencyLease(self._store, self._resource_key, lease_id)
            if timeout_ms == 0 or time.monotonic() >= deadline:
                return None
            await asyncio.sleep(0.02)


class LocalCircuitBreaker(CircuitBreaker):
    def __init__(self, policy: CircuitBreakerPolicy) -> None:
        self.policy = policy
        self.failures = 0
        self.state = "closed"
        self.opened_at = 0.0
        self.half_open_in_flight = 0
        self._lock = asyncio.Lock()

    async def allow(self) -> bool:
        if not self.policy.enabled:
            return True
        async with self._lock:
            if self.state == "closed":
                return True
            if self.state == "open":
                elapsed = time.monotonic() - self.opened_at
                if elapsed >= self.policy.recovery_timeout_seconds:
                    self.state = "half_open"
                    self.half_open_in_flight = 0
                else:
                    return False
            if self.state == "half_open":
                if self.half_open_in_flight >= self.policy.half_open_max_requests:
                    return False
                self.half_open_in_flight += 1
                return True
            return True

    async def record_success(self) -> None:
        if not self.policy.enabled:
            return
        async with self._lock:
            self.failures = 0
            self.state = "closed"
            self.half_open_in_flight = 0

    async def record_failure(self) -> None:
        if not self.policy.enabled:
            return
        async with self._lock:
            if self.state == "half_open":
                self.state = "open"
                self.opened_at = time.monotonic()
                self.half_open_in_flight = 0
                self.failures = self.policy.failure_threshold
                return
            self.failures += 1
            if self.failures >= self.policy.failure_threshold:
                self.state = "open"
                self.opened_at = time.monotonic()


@dataclass(slots=True)
class ToolRuntimeState:
    concurrency: ConcurrencyLimiter
    rate_limiter: RateLimiter | None
    circuit_breaker: CircuitBreaker


@dataclass(slots=True)
class TenantRuntimeState:
    concurrency: ConcurrencyLimiter
    rate_limiter: RateLimiter | None


class PolicyRuntime:
    def __init__(
        self,
        *,
        store: SQLStore | None = None,
        namespace: str = "opentoolplane",
        distributed: bool = True,
    ) -> None:
        self._tool_states: dict[str, ToolRuntimeState] = {}
        self._tenant_states: dict[str, TenantRuntimeState] = {}
        self._namespace = namespace
        self._store = store if distributed else None

    @property
    def distributed(self) -> bool:
        return self._store is not None

    async def ping(self) -> dict[str, str]:
        if self._store is None:
            return {"mode": "memory", "status": "ok"}
        store_ok = self._store.ping()
        return {"mode": "database", "status": "ok" if store_ok else "degraded"}

    async def aclose(self) -> None:
        return None

    def get_state(self, tool: ToolDefinition) -> ToolRuntimeState:
        state = self._tool_states.get(tool.name)
        if state is not None:
            return state
        rate_limiter: RateLimiter | None = None
        rate_policy: RateLimitPolicy = tool.policy.rate_limit
        if rate_policy.enabled:
            rate_limiter = self._make_rate_limiter(
                key=f"tool:{tool.name}:rate",
                capacity=rate_policy.capacity,
                refill_per_second=rate_policy.refill_per_second,
            )
        state = ToolRuntimeState(
            concurrency=self._make_concurrency_limiter(
                key=f"tool:{tool.name}:concurrency",
                limit=tool.policy.concurrency.max_in_flight,
            ),
            rate_limiter=rate_limiter,
            circuit_breaker=LocalCircuitBreaker(tool.policy.circuit_breaker),
        )
        self._tool_states[tool.name] = state
        return state

    def get_tenant_state(self, tenant_id: str, quota: TenantQuotaPolicy) -> TenantRuntimeState:
        state = self._tenant_states.get(tenant_id)
        if state is not None:
            return state
        rate_limiter: RateLimiter | None = None
        if quota.enabled:
            rate_limiter = self._make_rate_limiter(
                key=f"tenant:{tenant_id}:rate",
                capacity=quota.requests_per_minute,
                refill_per_second=quota.requests_per_minute / 60,
            )
        state = TenantRuntimeState(
            concurrency=self._make_concurrency_limiter(
                key=f"tenant:{tenant_id}:concurrency",
                limit=quota.max_concurrent_requests,
            ),
            rate_limiter=rate_limiter,
        )
        self._tenant_states[tenant_id] = state
        return state

    def _make_rate_limiter(self, *, key: str, capacity: int, refill_per_second: float) -> RateLimiter:
        if self._store is None:
            return InMemoryTokenBucket(capacity, refill_per_second)
        return DatabaseTokenBucket(self._store, self._prefixed(key), capacity, refill_per_second)

    def _make_concurrency_limiter(self, *, key: str, limit: int) -> ConcurrencyLimiter:
        if self._store is None:
            return InMemoryConcurrencyLimiter(limit)
        return DatabaseConcurrencyLimiter(self._store, self._prefixed(key), limit)

    def _prefixed(self, key: str) -> str:
        return f"{self._namespace}:{key}"

    @staticmethod
    def compute_backoff_ms(base_ms: int, max_backoff_ms: int, attempt: int) -> int:
        raw = min(max_backoff_ms, base_ms * (2 ** max(0, attempt - 1)))
        return int(raw * random.uniform(0.5, 1.0))
