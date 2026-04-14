from __future__ import annotations

import json
import sqlite3
import threading
import time
import uuid
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterator

from app.auth import AuthContext
from app.models import (
    AuditEvent,
    CallbackConfig,
    InvocationRequest,
    InvocationResult,
    JobStatus,
    ToolDefinition,
    WebhookDeliveryStatus,
)


@dataclass(slots=True)
class IdempotencyLookup:
    outcome: str
    result: InvocationResult | None = None


@dataclass(slots=True)
class ClaimedJobRecord:
    status: JobStatus
    request: InvocationRequest
    auth: AuthContext
    attempt_count: int
    lease_owner: str


@dataclass(slots=True)
class WebhookDeliveryRecord:
    status: WebhookDeliveryStatus
    payload: dict[str, Any]
    secret: str | None
    headers: dict[str, str]
    lease_owner: str | None


class SQLStore:
    def __init__(self, database_url: str) -> None:
        if not database_url.startswith("sqlite:///"):
            raise ValueError("This build currently supports sqlite:/// URLs only")
        database_path = database_url.removeprefix("sqlite:///")
        Path(database_path).parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(database_path, check_same_thread=False, isolation_level=None)
        self._conn.row_factory = sqlite3.Row
        self._lock = threading.Lock()
        self._configure()
        self._init_db()

    def _configure(self) -> None:
        with self._lock:
            self._conn.execute("PRAGMA journal_mode=WAL")
            self._conn.execute("PRAGMA synchronous=NORMAL")
            self._conn.execute("PRAGMA foreign_keys=ON")
            self._conn.execute("PRAGMA busy_timeout=3000")

    def _init_db(self) -> None:
        with self._lock:
            cursor = self._conn.cursor()
            cursor.executescript(
                """
                CREATE TABLE IF NOT EXISTS idempotency_entries (
                    key TEXT PRIMARY KEY,
                    tool_name TEXT NOT NULL,
                    request_hash TEXT NOT NULL,
                    status TEXT NOT NULL,
                    response_json TEXT,
                    created_at REAL NOT NULL,
                    updated_at REAL NOT NULL
                );

                CREATE TABLE IF NOT EXISTS cache_entries (
                    cache_key TEXT PRIMARY KEY,
                    tool_name TEXT NOT NULL,
                    response_json TEXT NOT NULL,
                    expires_at REAL NOT NULL,
                    created_at REAL NOT NULL
                );

                CREATE TABLE IF NOT EXISTS registry_tools (
                    name TEXT PRIMARY KEY,
                    definition_json TEXT NOT NULL,
                    created_at REAL NOT NULL,
                    updated_at REAL NOT NULL
                );

                CREATE TABLE IF NOT EXISTS jobs (
                    job_id TEXT PRIMARY KEY,
                    status TEXT NOT NULL,
                    tool_name TEXT NOT NULL,
                    tenant_id TEXT,
                    request_json TEXT NOT NULL,
                    auth_json TEXT NOT NULL,
                    created_at REAL NOT NULL,
                    updated_at REAL NOT NULL,
                    callback_json TEXT,
                    result_json TEXT,
                    error TEXT,
                    attempt_count INTEGER NOT NULL DEFAULT 0,
                    lease_owner TEXT,
                    lease_expires_at REAL
                );

                CREATE TABLE IF NOT EXISTS webhook_deliveries (
                    delivery_id TEXT PRIMARY KEY,
                    job_id TEXT NOT NULL,
                    tenant_id TEXT,
                    target_url TEXT NOT NULL,
                    secret TEXT,
                    headers_json TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    status TEXT NOT NULL,
                    attempt_count INTEGER NOT NULL,
                    max_attempts INTEGER NOT NULL,
                    next_attempt_at REAL NOT NULL,
                    timeout_ms INTEGER NOT NULL,
                    response_status INTEGER,
                    last_error TEXT,
                    created_at REAL NOT NULL,
                    updated_at REAL NOT NULL,
                    lease_owner TEXT,
                    lease_expires_at REAL
                );

                CREATE TABLE IF NOT EXISTS audit_events (
                    event_id TEXT PRIMARY KEY,
                    timestamp REAL NOT NULL,
                    actor TEXT NOT NULL,
                    tenant_id TEXT,
                    action TEXT NOT NULL,
                    resource_type TEXT NOT NULL,
                    resource_id TEXT NOT NULL,
                    outcome TEXT NOT NULL,
                    metadata_json TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS rate_limit_state (
                    bucket_key TEXT PRIMARY KEY,
                    tokens REAL NOT NULL,
                    updated_at REAL NOT NULL
                );

                CREATE TABLE IF NOT EXISTS concurrency_leases (
                    resource_key TEXT NOT NULL,
                    lease_id TEXT NOT NULL,
                    expires_at REAL NOT NULL,
                    created_at REAL NOT NULL,
                    PRIMARY KEY (resource_key, lease_id)
                );

                CREATE INDEX IF NOT EXISTS idx_registry_updated ON registry_tools (updated_at DESC);
                CREATE INDEX IF NOT EXISTS idx_jobs_tenant_status ON jobs (tenant_id, status);
                CREATE INDEX IF NOT EXISTS idx_jobs_claim ON jobs (status, lease_expires_at, created_at);
                CREATE INDEX IF NOT EXISTS idx_webhook_due ON webhook_deliveries (status, next_attempt_at, lease_expires_at);
                CREATE INDEX IF NOT EXISTS idx_audit_timestamp ON audit_events (timestamp DESC);
                CREATE INDEX IF NOT EXISTS idx_concurrency_expiry ON concurrency_leases (resource_key, expires_at);
                """
            )
            self._conn.commit()

    def dispose(self) -> None:
        with self._lock:
            self._conn.close()

    def ping(self) -> bool:
        with self._lock:
            self._conn.execute("SELECT 1")
        return True

    @contextmanager
    def _tx(self, *, immediate: bool = False) -> Iterator[sqlite3.Cursor]:
        with self._lock:
            cursor = self._conn.cursor()
            cursor.execute("BEGIN IMMEDIATE" if immediate else "BEGIN")
            try:
                yield cursor
            except Exception:
                self._conn.rollback()
                raise
            else:
                self._conn.commit()

    def reserve_idempotency(self, *, key: str, tool_name: str, request_hash: str) -> IdempotencyLookup:
        now = time.time()
        with self._tx(immediate=True) as cursor:
            existing = cursor.execute(
                "SELECT * FROM idempotency_entries WHERE key = ?",
                (key,),
            ).fetchone()
            if existing is None:
                cursor.execute(
                    """
                    INSERT INTO idempotency_entries (key, tool_name, request_hash, status, response_json, created_at, updated_at)
                    VALUES (?, ?, ?, 'in_progress', NULL, ?, ?)
                    """,
                    (key, tool_name, request_hash, now, now),
                )
                return IdempotencyLookup(outcome="owner")
            if existing["tool_name"] != tool_name or existing["request_hash"] != request_hash:
                return IdempotencyLookup(outcome="conflict")
            if existing["status"] == "completed" and existing["response_json"]:
                return IdempotencyLookup(
                    outcome="replay",
                    result=InvocationResult.model_validate(json.loads(existing["response_json"])),
                )
            return IdempotencyLookup(outcome="in_progress")

    def fulfill_idempotency(self, key: str, result: InvocationResult) -> None:
        now = time.time()
        with self._tx(immediate=True) as cursor:
            cursor.execute(
                "UPDATE idempotency_entries SET status = 'completed', response_json = ?, updated_at = ? WHERE key = ?",
                (self._to_json(result.model_dump()), now, key),
            )

    def release_failed_idempotency(self, key: str) -> None:
        now = time.time()
        with self._tx(immediate=True) as cursor:
            cursor.execute(
                "UPDATE idempotency_entries SET status = 'failed', updated_at = ? WHERE key = ?",
                (now, key),
            )

    def get_cache(self, cache_key: str) -> InvocationResult | None:
        now = time.time()
        with self._tx(immediate=True) as cursor:
            row = cursor.execute(
                "SELECT * FROM cache_entries WHERE cache_key = ?",
                (cache_key,),
            ).fetchone()
            if row is None:
                return None
            if row["expires_at"] < now:
                cursor.execute("DELETE FROM cache_entries WHERE cache_key = ?", (cache_key,))
                return None
            return InvocationResult.model_validate(json.loads(row["response_json"]))

    def set_cache(self, cache_key: str, tool_name: str, result: InvocationResult, ttl_seconds: int) -> None:
        now = time.time()
        expires_at = now + ttl_seconds
        with self._tx(immediate=True) as cursor:
            cursor.execute(
                """
                INSERT INTO cache_entries (cache_key, tool_name, response_json, expires_at, created_at)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(cache_key) DO UPDATE SET
                    tool_name = excluded.tool_name,
                    response_json = excluded.response_json,
                    expires_at = excluded.expires_at,
                    created_at = excluded.created_at
                """,
                (cache_key, tool_name, self._to_json(result.model_dump()), expires_at, now),
            )

    def upsert_tool_definition(self, tool: ToolDefinition) -> ToolDefinition:
        now = time.time()
        with self._tx(immediate=True) as cursor:
            existing = cursor.execute(
                "SELECT created_at FROM registry_tools WHERE name = ?",
                (tool.name,),
            ).fetchone()
            created_at = existing["created_at"] if existing else now
            cursor.execute(
                """
                INSERT INTO registry_tools (name, definition_json, created_at, updated_at)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(name) DO UPDATE SET
                    definition_json = excluded.definition_json,
                    updated_at = excluded.updated_at
                """,
                (tool.name, self._to_json(tool.model_dump()), created_at, now),
            )
        return tool

    def get_tool_definition(self, name: str) -> ToolDefinition | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM registry_tools WHERE name = ?",
                (name,),
            ).fetchone()
            if row is None:
                return None
            return ToolDefinition.model_validate(json.loads(row["definition_json"]))

    def list_tool_definitions(self) -> list[ToolDefinition]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM registry_tools ORDER BY name ASC"
            ).fetchall()
            return [ToolDefinition.model_validate(json.loads(row["definition_json"])) for row in rows]

    def create_job(self, status: JobStatus, request: InvocationRequest, auth: AuthContext) -> None:
        with self._tx(immediate=True) as cursor:
            cursor.execute(
                """
                INSERT INTO jobs (
                    job_id, status, tool_name, tenant_id, request_json, auth_json,
                    created_at, updated_at, callback_json, result_json, error,
                    attempt_count, lease_owner, lease_expires_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    status.job_id,
                    status.status,
                    status.tool_name,
                    status.tenant_id,
                    self._to_json(request.model_dump()),
                    self._to_json(self._auth_to_json(auth)),
                    status.created_at,
                    status.updated_at,
                    self._to_json(status.callback.model_dump()) if status.callback else None,
                    self._to_json(status.result.model_dump()) if status.result else None,
                    status.error,
                    0,
                    None,
                    None,
                ),
            )

    def get_job(self, job_id: str) -> JobStatus | None:
        with self._lock:
            row = self._conn.execute("SELECT * FROM jobs WHERE job_id = ?", (job_id,)).fetchone()
            if row is None:
                return None
            return self._row_to_job(row)

    def count_active_jobs_for_tenant(self, tenant_id: str) -> int:
        with self._lock:
            row = self._conn.execute(
                "SELECT COUNT(*) AS count FROM jobs WHERE tenant_id = ? AND status IN ('queued', 'running')",
                (tenant_id,),
            ).fetchone()
            return int(row["count"])

    def claim_jobs(self, *, limit: int, worker_id: str, lease_seconds: int) -> list[ClaimedJobRecord]:
        now = time.time()
        lease_expires_at = now + lease_seconds
        claimed: list[ClaimedJobRecord] = []
        with self._tx(immediate=True) as cursor:
            rows = cursor.execute(
                """
                SELECT job_id FROM jobs
                WHERE status = 'queued'
                   OR (status = 'running' AND lease_expires_at IS NOT NULL AND lease_expires_at < ?)
                ORDER BY created_at ASC
                LIMIT ?
                """,
                (now, max(limit * 5, limit)),
            ).fetchall()
            for row in rows:
                updated = cursor.execute(
                    """
                    UPDATE jobs
                    SET status = 'running', updated_at = ?, attempt_count = attempt_count + 1,
                        lease_owner = ?, lease_expires_at = ?
                    WHERE job_id = ?
                      AND (
                        status = 'queued'
                        OR (status = 'running' AND lease_expires_at IS NOT NULL AND lease_expires_at < ?)
                      )
                    """,
                    (now, worker_id, lease_expires_at, row["job_id"], now),
                )
                if updated.rowcount != 1:
                    continue
                claimed_row = cursor.execute(
                    "SELECT * FROM jobs WHERE job_id = ?",
                    (row["job_id"],),
                ).fetchone()
                claimed.append(self._row_to_claimed_job(claimed_row))
                if len(claimed) >= limit:
                    break
        return claimed

    def complete_job(self, job_id: str, *, worker_id: str, result: InvocationResult) -> JobStatus | None:
        now = time.time()
        with self._tx(immediate=True) as cursor:
            updated = cursor.execute(
                """
                UPDATE jobs
                SET status = 'completed', updated_at = ?, result_json = ?, error = NULL,
                    lease_owner = NULL, lease_expires_at = NULL
                WHERE job_id = ? AND lease_owner = ?
                """,
                (now, self._to_json(result.model_dump()), job_id, worker_id),
            )
            if updated.rowcount != 1:
                return None
            row = cursor.execute("SELECT * FROM jobs WHERE job_id = ?", (job_id,)).fetchone()
            return self._row_to_job(row)

    def fail_job(self, job_id: str, *, worker_id: str, error: str) -> JobStatus | None:
        now = time.time()
        with self._tx(immediate=True) as cursor:
            updated = cursor.execute(
                """
                UPDATE jobs
                SET status = 'failed', updated_at = ?, error = ?,
                    lease_owner = NULL, lease_expires_at = NULL
                WHERE job_id = ? AND lease_owner = ?
                """,
                (now, error, job_id, worker_id),
            )
            if updated.rowcount != 1:
                return None
            row = cursor.execute("SELECT * FROM jobs WHERE job_id = ?", (job_id,)).fetchone()
            return self._row_to_job(row)

    def create_delivery(self, job: JobStatus, payload: dict[str, Any]) -> WebhookDeliveryStatus:
        if job.callback is None:
            raise ValueError("Cannot create webhook delivery without callback")
        now = time.time()
        delivery_id = str(uuid.uuid4())
        callback: CallbackConfig = job.callback
        status = WebhookDeliveryStatus(
            delivery_id=delivery_id,
            job_id=job.job_id,
            tenant_id=job.tenant_id,
            target_url=str(callback.url),
            status="pending",
            attempt_count=0,
            max_attempts=callback.max_attempts,
            next_attempt_at=now,
            timeout_ms=callback.timeout_ms,
            created_at=now,
            updated_at=now,
        )
        with self._tx(immediate=True) as cursor:
            cursor.execute(
                """
                INSERT INTO webhook_deliveries (
                    delivery_id, job_id, tenant_id, target_url, secret, headers_json, payload_json,
                    status, attempt_count, max_attempts, next_attempt_at, timeout_ms,
                    response_status, last_error, created_at, updated_at, lease_owner, lease_expires_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    status.delivery_id,
                    status.job_id,
                    status.tenant_id,
                    status.target_url,
                    callback.secret,
                    self._to_json(callback.headers),
                    self._to_json(payload),
                    status.status,
                    status.attempt_count,
                    status.max_attempts,
                    status.next_attempt_at,
                    status.timeout_ms,
                    status.response_status,
                    status.last_error,
                    status.created_at,
                    status.updated_at,
                    None,
                    None,
                ),
            )
        return status

    def claim_due_deliveries(
        self,
        *,
        limit: int,
        worker_id: str,
        lease_seconds: int,
    ) -> list[WebhookDeliveryRecord]:
        now = time.time()
        lease_expires_at = now + lease_seconds
        claimed: list[WebhookDeliveryRecord] = []
        with self._tx(immediate=True) as cursor:
            rows = cursor.execute(
                """
                SELECT delivery_id FROM webhook_deliveries
                WHERE (status IN ('pending', 'retry_scheduled') AND next_attempt_at <= ?)
                   OR (status = 'delivering' AND lease_expires_at IS NOT NULL AND lease_expires_at < ?)
                ORDER BY next_attempt_at ASC
                LIMIT ?
                """,
                (now, now, max(limit * 5, limit)),
            ).fetchall()
            for row in rows:
                updated = cursor.execute(
                    """
                    UPDATE webhook_deliveries
                    SET status = 'delivering', updated_at = ?, attempt_count = attempt_count + 1,
                        lease_owner = ?, lease_expires_at = ?
                    WHERE delivery_id = ?
                      AND (
                        (status IN ('pending', 'retry_scheduled') AND next_attempt_at <= ?)
                        OR (status = 'delivering' AND lease_expires_at IS NOT NULL AND lease_expires_at < ?)
                      )
                    """,
                    (now, worker_id, lease_expires_at, row["delivery_id"], now, now),
                )
                if updated.rowcount != 1:
                    continue
                claimed_row = cursor.execute(
                    "SELECT * FROM webhook_deliveries WHERE delivery_id = ?",
                    (row["delivery_id"],),
                ).fetchone()
                claimed.append(self._row_to_delivery(claimed_row))
                if len(claimed) >= limit:
                    break
        return claimed

    def complete_delivery(
        self,
        delivery_id: str,
        *,
        worker_id: str,
        response_status: int | None,
    ) -> WebhookDeliveryStatus | None:
        now = time.time()
        with self._tx(immediate=True) as cursor:
            updated = cursor.execute(
                """
                UPDATE webhook_deliveries
                SET status = 'completed', response_status = ?, last_error = NULL, updated_at = ?,
                    lease_owner = NULL, lease_expires_at = NULL
                WHERE delivery_id = ? AND lease_owner = ?
                """,
                (response_status, now, delivery_id, worker_id),
            )
            if updated.rowcount != 1:
                return None
            row = cursor.execute(
                "SELECT * FROM webhook_deliveries WHERE delivery_id = ?",
                (delivery_id,),
            ).fetchone()
            return self._delivery_status_from_row(row)

    def retry_delivery(
        self,
        delivery_id: str,
        *,
        worker_id: str,
        response_status: int | None,
        last_error: str,
        next_attempt_at: float,
    ) -> WebhookDeliveryStatus | None:
        now = time.time()
        with self._tx(immediate=True) as cursor:
            updated = cursor.execute(
                """
                UPDATE webhook_deliveries
                SET status = 'retry_scheduled', response_status = ?, last_error = ?, next_attempt_at = ?,
                    updated_at = ?, lease_owner = NULL, lease_expires_at = NULL
                WHERE delivery_id = ? AND lease_owner = ?
                """,
                (response_status, last_error, next_attempt_at, now, delivery_id, worker_id),
            )
            if updated.rowcount != 1:
                return None
            row = cursor.execute(
                "SELECT * FROM webhook_deliveries WHERE delivery_id = ?",
                (delivery_id,),
            ).fetchone()
            return self._delivery_status_from_row(row)

    def dead_letter_delivery(
        self,
        delivery_id: str,
        *,
        worker_id: str,
        response_status: int | None,
        last_error: str,
    ) -> WebhookDeliveryStatus | None:
        now = time.time()
        with self._tx(immediate=True) as cursor:
            updated = cursor.execute(
                """
                UPDATE webhook_deliveries
                SET status = 'dead_letter', response_status = ?, last_error = ?, updated_at = ?,
                    lease_owner = NULL, lease_expires_at = NULL
                WHERE delivery_id = ? AND lease_owner = ?
                """,
                (response_status, last_error, now, delivery_id, worker_id),
            )
            if updated.rowcount != 1:
                return None
            row = cursor.execute(
                "SELECT * FROM webhook_deliveries WHERE delivery_id = ?",
                (delivery_id,),
            ).fetchone()
            return self._delivery_status_from_row(row)

    def list_job_deliveries(self, job_id: str) -> list[WebhookDeliveryStatus]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM webhook_deliveries WHERE job_id = ? ORDER BY created_at ASC",
                (job_id,),
            ).fetchall()
            return [self._delivery_status_from_row(row) for row in rows]

    def append_audit_event(self, event: AuditEvent) -> None:
        with self._tx(immediate=True) as cursor:
            cursor.execute(
                """
                INSERT INTO audit_events (
                    event_id, timestamp, actor, tenant_id, action, resource_type,
                    resource_id, outcome, metadata_json
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    event.event_id,
                    event.timestamp,
                    event.actor,
                    event.tenant_id,
                    event.action,
                    event.resource_type,
                    event.resource_id,
                    event.outcome,
                    self._to_json(event.metadata),
                ),
            )

    def list_audit_events(self, *, limit: int = 100, tenant_id: str | None = None) -> list[AuditEvent]:
        with self._lock:
            if tenant_id:
                rows = self._conn.execute(
                    "SELECT * FROM audit_events WHERE tenant_id = ? ORDER BY timestamp DESC LIMIT ?",
                    (tenant_id, limit),
                ).fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT * FROM audit_events ORDER BY timestamp DESC LIMIT ?",
                    (limit,),
                ).fetchall()
            return [self._row_to_audit_event(row) for row in rows]

    def acquire_rate_limit_token(self, bucket_key: str, *, capacity: int, refill_per_second: float) -> bool:
        now = time.monotonic()
        with self._tx(immediate=True) as cursor:
            row = cursor.execute(
                "SELECT * FROM rate_limit_state WHERE bucket_key = ?",
                (bucket_key,),
            ).fetchone()
            if row is None:
                tokens = float(capacity)
                updated_at = now
            else:
                tokens = float(row["tokens"])
                updated_at = float(row["updated_at"])
            elapsed = max(0.0, now - updated_at)
            tokens = min(float(capacity), tokens + elapsed * refill_per_second)
            allowed = tokens >= 1.0
            if allowed:
                tokens -= 1.0
            cursor.execute(
                """
                INSERT INTO rate_limit_state (bucket_key, tokens, updated_at)
                VALUES (?, ?, ?)
                ON CONFLICT(bucket_key) DO UPDATE SET
                    tokens = excluded.tokens,
                    updated_at = excluded.updated_at
                """,
                (bucket_key, tokens, now),
            )
            return allowed

    def acquire_concurrency_slot(self, resource_key: str, *, limit: int, lease_id: str, lease_ms: int) -> bool:
        now = time.time()
        expires_at = now + (lease_ms / 1000)
        with self._tx(immediate=True) as cursor:
            cursor.execute(
                "DELETE FROM concurrency_leases WHERE resource_key = ? AND expires_at <= ?",
                (resource_key, now),
            )
            row = cursor.execute(
                "SELECT COUNT(*) AS count FROM concurrency_leases WHERE resource_key = ?",
                (resource_key,),
            ).fetchone()
            if int(row["count"]) >= limit:
                return False
            cursor.execute(
                "INSERT INTO concurrency_leases (resource_key, lease_id, expires_at, created_at) VALUES (?, ?, ?, ?)",
                (resource_key, lease_id, expires_at, now),
            )
            return True

    def release_concurrency_slot(self, resource_key: str, lease_id: str) -> None:
        with self._tx(immediate=True) as cursor:
            cursor.execute(
                "DELETE FROM concurrency_leases WHERE resource_key = ? AND lease_id = ?",
                (resource_key, lease_id),
            )

    def _row_to_job(self, row: sqlite3.Row) -> JobStatus:
        callback = json.loads(row["callback_json"]) if row["callback_json"] else None
        result = json.loads(row["result_json"]) if row["result_json"] else None
        return JobStatus(
            job_id=row["job_id"],
            status=row["status"],
            tool_name=row["tool_name"],
            tenant_id=row["tenant_id"],
            created_at=row["created_at"],
            updated_at=row["updated_at"],
            callback=CallbackConfig.model_validate(callback) if callback else None,
            result=InvocationResult.model_validate(result) if result else None,
            error=row["error"],
        )

    def _row_to_claimed_job(self, row: sqlite3.Row) -> ClaimedJobRecord:
        request = InvocationRequest.model_validate(json.loads(row["request_json"]))
        auth_payload = json.loads(row["auth_json"])
        auth = AuthContext(
            principal=auth_payload["principal"],
            scopes=frozenset(auth_payload.get("scopes", [])),
            tenant_id=auth_payload.get("tenant_id"),
        )
        return ClaimedJobRecord(
            status=self._row_to_job(row),
            request=request,
            auth=auth,
            attempt_count=int(row["attempt_count"]),
            lease_owner=row["lease_owner"],
        )

    def _row_to_delivery(self, row: sqlite3.Row) -> WebhookDeliveryRecord:
        return WebhookDeliveryRecord(
            status=self._delivery_status_from_row(row),
            payload=json.loads(row["payload_json"]),
            secret=row["secret"],
            headers=json.loads(row["headers_json"]),
            lease_owner=row["lease_owner"],
        )

    def _delivery_status_from_row(self, row: sqlite3.Row) -> WebhookDeliveryStatus:
        return WebhookDeliveryStatus(
            delivery_id=row["delivery_id"],
            job_id=row["job_id"],
            tenant_id=row["tenant_id"],
            target_url=row["target_url"],
            status=row["status"],
            attempt_count=row["attempt_count"],
            max_attempts=row["max_attempts"],
            next_attempt_at=row["next_attempt_at"],
            timeout_ms=row["timeout_ms"],
            created_at=row["created_at"],
            updated_at=row["updated_at"],
            response_status=row["response_status"],
            last_error=row["last_error"],
        )

    def _row_to_audit_event(self, row: sqlite3.Row) -> AuditEvent:
        return AuditEvent(
            event_id=row["event_id"],
            timestamp=row["timestamp"],
            actor=row["actor"],
            tenant_id=row["tenant_id"],
            action=row["action"],
            resource_type=row["resource_type"],
            resource_id=row["resource_id"],
            outcome=row["outcome"],
            metadata=json.loads(row["metadata_json"]),
        )

    @staticmethod
    def _auth_to_json(auth: AuthContext) -> dict[str, Any]:
        return {
            "principal": auth.principal,
            "scopes": sorted(auth.scopes),
            "tenant_id": auth.tenant_id,
        }

    @staticmethod
    def _to_json(value: Any) -> str:
        return json.dumps(value, sort_keys=True, default=str)


SQLiteStore = SQLStore
