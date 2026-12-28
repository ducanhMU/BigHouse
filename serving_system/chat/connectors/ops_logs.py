"""Read-only Ops & Logs connectors (Elasticsearch, Airflow REST API v2, Trino ops)."""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
import re
from time import monotonic
from typing import Any
from urllib.parse import quote

import httpx
import trino
from trino.auth import BasicAuthentication
import urllib3

from chat.config import Settings

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

_REDACTION_PATTERNS: list[tuple[re.Pattern[str], str]] = [
    (re.compile(r"(?i)(bearer\s+)[A-Za-z0-9._\-+/=]{12,}"), r"\1[REDACTED]"),
    (re.compile(r"(?i)(basic\s+)[A-Za-z0-9+/=]{8,}"), r"\1[REDACTED]"),
    (
        re.compile(r"(?i)((?:password|passwd|pwd|secret|token|api[_-]?key|authorization)\s*[:=]\s*['\"]?)([^\s'\",;}{]{4,})"),
        r"\1[REDACTED]",
    ),
    (re.compile(r"\bAIza[0-9A-Za-z_\-]{20,}\b"), "[REDACTED_API_KEY]"),
    (re.compile(r"\bAQ\.[0-9A-Za-z_\-]{20,}\b"), "[REDACTED_API_KEY]"),
    (re.compile(r"\beyJ[A-Za-z0-9_\-]{10,}\.[A-Za-z0-9_\-]{10,}\.[A-Za-z0-9_\-]{10,}\b"), "[REDACTED_JWT]"),
]

_SAFE_STATUS_RE = re.compile(r"^[A-Za-z_]{2,20}$")


def redact_secrets(text: str, max_len: int = 800) -> str:
    """Mask secret-like strings before returning log messages to the LLM."""
    cleaned = text or ""
    for pattern, repl in _REDACTION_PATTERNS:
        cleaned = pattern.sub(repl, cleaned)
    if len(cleaned) > max_len:
        cleaned = cleaned[:max_len] + "… [truncated]"
    return cleaned


def _serialize_cell(value: Any) -> Any:
    if isinstance(value, datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return value.isoformat()
    if isinstance(value, str):
        return redact_secrets(value, max_len=400)
    if isinstance(value, (int, float, bool)) or value is None:
        return value
    return redact_secrets(str(value), max_len=400)


class ElasticsearchLogsClient:
    """Async read-only Elasticsearch client restricted to _search on logs-docker-*."""

    def __init__(self, settings: Settings) -> None:
        self._index = settings.es_logs_index
        self._client = httpx.AsyncClient(
            base_url=settings.elasticsearch_url,
            auth=(settings.es_user, settings.es_password),
            headers={"Accept": "application/json"},
            timeout=settings.http_timeout_seconds,
        )

    async def aclose(self) -> None:
        await self._client.aclose()

    async def search_airflow_task_logs(
        self,
        dag_id: str | None = None,
        task_id: str | None = None,
        run_id: str | None = None,
        only_errors: bool = False,
        keyword: str | None = None,
        hours: int = 72,
        limit: int = 20,
    ) -> dict[str, Any]:
        safe_hours = max(1, min(int(hours), 720))
        safe_limit = max(1, min(int(limit), 50))
        filters: list[dict[str, Any]] = [
            {"term": {"container.name": "airflow-task"}},
            {"range": {"@timestamp": {"gte": f"now-{safe_hours}h"}}},
        ]
        if dag_id and dag_id.strip():
            filters.append({"term": {"airflow.dag_id": dag_id.strip()}})
        if task_id and task_id.strip():
            filters.append({"term": {"airflow.task_id": task_id.strip()}})
        if run_id and run_id.strip():
            filters.append({"term": {"airflow.run_id": run_id.strip()}})
        if only_errors:
            filters.append({"term": {"log.level": "error"}})

        must: list[dict[str, Any]] = []
        if keyword and keyword.strip():
            must.append({"match": {"message": {"query": keyword.strip()}}})

        body = {
            "size": safe_limit,
            "sort": [{"@timestamp": "desc"}],
            "query": {"bool": {"filter": filters, "must": must}},
        }
        resp = await self._client.post(f"/{self._index}/_search", json=body)
        resp.raise_for_status()
        payload = resp.json()
        hits = payload.get("hits", {}).get("hits", [])
        logs = []
        for hit in hits:
            src = hit.get("_source", {})
            af = src.get("airflow") or {}
            lg = src.get("log") or {}
            logs.append(
                {
                    "timestamp": src.get("@timestamp"),
                    "dag_id": af.get("dag_id"),
                    "task_id": af.get("task_id"),
                    "run_id": af.get("run_id"),
                    "attempt": af.get("attempt"),
                    "level": lg.get("level"),
                    "message": redact_secrets(str(src.get("message", "")), max_len=800),
                }
            )
        return {
            "index": self._index,
            "hours": safe_hours,
            "only_errors": bool(only_errors),
            "total_hits": payload.get("hits", {}).get("total", {}).get("value", len(hits)),
            "returned": len(logs),
            "logs": logs,
        }

    async def search_container_logs(
        self,
        container_name: str | None = None,
        service_name: str | None = None,
        keyword: str | None = None,
        hours: int = 6,
        limit: int = 25,
    ) -> dict[str, Any]:
        safe_hours = max(1, min(int(hours), 168))
        safe_limit = max(1, min(int(limit), 50))
        filters: list[dict[str, Any]] = [
            {"range": {"@timestamp": {"gte": f"now-{safe_hours}h"}}},
        ]
        if container_name and container_name.strip():
            filters.append({"term": {"container.name": container_name.strip()}})
        if service_name and service_name.strip():
            filters.append({"term": {"service.name": service_name.strip()}})

        must: list[dict[str, Any]] = []
        if keyword and keyword.strip():
            must.append({"match": {"message": {"query": keyword.strip()}}})

        body = {
            "size": safe_limit,
            "sort": [{"@timestamp": "desc"}],
            "query": {"bool": {"filter": filters, "must": must}},
        }
        resp = await self._client.post(f"/{self._index}/_search", json=body)
        resp.raise_for_status()
        payload = resp.json()
        hits = payload.get("hits", {}).get("hits", [])
        logs = []
        for hit in hits:
            src = hit.get("_source", {})
            container = src.get("container") or {}
            service = src.get("service") or {}
            lg = src.get("log") or {}
            logs.append(
                {
                    "timestamp": src.get("@timestamp"),
                    "container": container.get("name"),
                    "service": service.get("name"),
                    "level": lg.get("level"),
                    "message": redact_secrets(str(src.get("message", "")), max_len=600),
                }
            )
        return {
            "index": self._index,
            "hours": safe_hours,
            "total_hits": payload.get("hits", {}).get("total", {}).get("value", len(hits)),
            "returned": len(logs),
            "logs": logs,
        }

    async def list_log_containers(self, hours: int = 24) -> dict[str, Any]:
        safe_hours = max(1, min(int(hours), 168))
        body = {
            "size": 0,
            "query": {"range": {"@timestamp": {"gte": f"now-{safe_hours}h"}}},
            "aggs": {
                "containers": {"terms": {"field": "container.name", "size": 30}},
                "levels": {"terms": {"field": "log.level", "size": 10}},
            },
        }
        resp = await self._client.post(f"/{self._index}/_search", json=body)
        resp.raise_for_status()
        aggs = resp.json().get("aggregations", {})
        containers = [
            {"container": b.get("key"), "doc_count": b.get("doc_count")}
            for b in aggs.get("containers", {}).get("buckets", [])
        ]
        levels = [
            {"level": b.get("key"), "doc_count": b.get("doc_count")}
            for b in aggs.get("levels", {}).get("buckets", [])
        ]
        return {
            "index": self._index,
            "hours": safe_hours,
            "containers": containers,
            "log_levels": levels,
        }


class AirflowClient:
    """Async read-only Airflow 3 REST API v2 client using Viewer account."""

    def __init__(self, settings: Settings) -> None:
        self._user = settings.airflow_user
        self._password = settings.airflow_password
        self._token: str = ""
        self._token_expires_at: float = 0.0
        self._lock = asyncio.Lock()
        self._client = httpx.AsyncClient(
            base_url=settings.airflow_url,
            headers={"Accept": "application/json"},
            timeout=settings.http_timeout_seconds,
        )

    async def aclose(self) -> None:
        await self._client.aclose()

    async def _ensure_token(self, force: bool = False) -> str:
        async with self._lock:
            if not force and self._token and monotonic() < self._token_expires_at:
                return self._token
            resp = await self._client.post(
                "/auth/token",
                json={"username": self._user, "password": self._password},
            )
            resp.raise_for_status()
            token = resp.json().get("access_token", "")
            if not token:
                raise RuntimeError("Airflow /auth/token did not return access_token")
            self._token = token
            self._token_expires_at = monotonic() + 600.0
            return self._token

    async def _get(self, path: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        token = await self._ensure_token()
        resp = await self._client.get(
            path,
            params=params,
            headers={"Authorization": f"Bearer {token}"},
        )
        if resp.status_code == 401:
            token = await self._ensure_token(force=True)
            resp = await self._client.get(
                path,
                params=params,
                headers={"Authorization": f"Bearer {token}"},
            )
        resp.raise_for_status()
        return resp.json()

    async def list_dags(self, limit: int = 25) -> dict[str, Any]:
        safe_limit = max(1, min(int(limit), 100))
        payload = await self._get("/api/v2/dags", params={"limit": safe_limit})
        dags = [
            {
                "dag_id": d.get("dag_id"),
                "is_paused": d.get("is_paused"),
                "description": (d.get("description") or "")[:240],
                "timetable_description": d.get("timetable_description"),
                "tags": [t.get("name") for t in (d.get("tags") or []) if t.get("name")],
            }
            for d in payload.get("dags", [])
        ]
        return {"total_entries": payload.get("total_entries", len(dags)), "dags": dags}

    async def get_dag_runs(
        self,
        dag_id: str,
        state: str | None = None,
        limit: int = 10,
    ) -> dict[str, Any]:
        clean_dag = dag_id.strip()
        if not clean_dag:
            return {"error": "dag_id là bắt buộc."}
        safe_limit = max(1, min(int(limit), 30))
        # Per serving_system/README.md: sort by run_after because manual runs have null logical_date.
        params: dict[str, Any] = {"order_by": "-run_after", "limit": safe_limit}
        if state and state.strip():
            params["state"] = state.strip().lower()
        encoded_dag = quote(clean_dag, safe="")
        payload = await self._get(f"/api/v2/dags/{encoded_dag}/dagRuns", params=params)
        runs = [
            {
                "dag_id": r.get("dag_id"),
                "dag_run_id": r.get("dag_run_id"),
                "state": r.get("state"),
                "run_type": r.get("run_type"),
                "run_after": r.get("run_after"),
                "start_date": r.get("start_date"),
                "end_date": r.get("end_date"),
                "logical_date": r.get("logical_date"),
            }
            for r in payload.get("dag_runs", [])
        ]
        return {
            "dag_id": clean_dag,
            "total_entries": payload.get("total_entries", len(runs)),
            "dag_runs": runs,
        }

    async def get_task_instances(
        self,
        dag_id: str,
        dag_run_id: str,
        state: str | None = None,
        limit: int = 50,
    ) -> dict[str, Any]:
        clean_dag = dag_id.strip()
        clean_run = dag_run_id.strip()
        if not clean_dag or not clean_run:
            return {"error": "Cả dag_id và dag_run_id đều là bắt buộc."}
        safe_limit = max(1, min(int(limit), 100))
        params: dict[str, Any] = {"limit": safe_limit}
        if state and state.strip():
            params["state"] = state.strip().lower()
        candidates = [clean_run]
        if clean_run.endswith("Z"):
            candidates.append(clean_run[:-1] + "+00:00")
        elif clean_run.endswith("+00:00"):
            candidates.append(clean_run[:-6] + "Z")

        encoded_dag = quote(clean_dag, safe="")
        payload: dict[str, Any] | None = None
        resolved_run = clean_run
        for candidate in candidates:
            encoded_run = quote(candidate, safe="")
            try:
                payload = await self._get(
                    f"/api/v2/dags/{encoded_dag}/dagRuns/{encoded_run}/taskInstances",
                    params=params,
                )
                resolved_run = candidate
                break
            except httpx.HTTPStatusError as exc:
                if exc.response.status_code != 404:
                    raise
        if payload is None:
            return {
                "error": (
                    f"Không tìm thấy dag_run_id '{clean_run}' của DAG '{clean_dag}'. "
                    "Hãy dùng nguyên văn dag_run_id (thường có đuôi +00:00) từ airflow_get_dag_runs."
                )
            }
        tasks = [
            {
                "task_id": t.get("task_id"),
                "state": t.get("state"),
                "try_number": t.get("try_number"),
                "start_date": t.get("start_date"),
                "end_date": t.get("end_date"),
                "duration": t.get("duration"),
                "operator": t.get("operator"),
            }
            for t in payload.get("task_instances", [])
        ]
        return {
            "dag_id": clean_dag,
            "dag_run_id": resolved_run,
            "total_entries": payload.get("total_entries", len(tasks)),
            "task_instances": tasks,
        }


class TrinoOpsClient:
    """Read-only Trino client scoped strictly to ops.public.ingest_log / ingest_checkpoint."""

    def __init__(self, settings: Settings) -> None:
        self._host = settings.trino_host
        self._port = settings.trino_port
        self._user = settings.trino_ops_user
        self._password = settings.trino_ops_password
        self._verify = settings.trino_verify_ssl
        self._timeout = settings.http_timeout_seconds

    def _query_sync(self, sql: str, params: list[Any] | None = None) -> list[dict[str, Any]]:
        conn = trino.dbapi.connect(
            host=self._host,
            port=self._port,
            user=self._user,
            http_scheme="https",
            auth=BasicAuthentication(self._user, self._password),
            verify=self._verify,
            catalog="ops",
            schema="public",
            request_timeout=self._timeout,
        )
        try:
            cur = conn.cursor()
            cur.execute(sql, params or None)
            rows = cur.fetchall()
            cols = [desc[0] for desc in (cur.description or [])]
            return [{col: _serialize_cell(val) for col, val in zip(cols, row)} for row in rows]
        finally:
            conn.close()

    async def get_ingest_logs(
        self,
        table_filter: str | None = None,
        status: str | None = None,
        limit: int = 20,
    ) -> dict[str, Any]:
        safe_limit = max(1, min(int(limit), 50))
        clauses: list[str] = []
        params: list[Any] = []
        if table_filter and table_filter.strip():
            like = f"%{table_filter.strip().lower()}%"
            clauses.append("(LOWER(table_key) LIKE ? OR LOWER(target_table) LIKE ?)")
            params.extend([like, like])
        if status and status.strip():
            clean_status = status.strip().upper()
            if not _SAFE_STATUS_RE.match(clean_status):
                return {"error": "status không hợp lệ."}
            clauses.append("UPPER(status) = ?")
            params.append(clean_status)

        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        sql = (
            "SELECT table_key, target_table, mode, batch_id, started_at, finished_at, "
            f"row_count, status, message FROM ops.public.ingest_log {where} "
            f"ORDER BY started_at DESC LIMIT {safe_limit}"
        )
        rows = await asyncio.to_thread(self._query_sync, sql, params)
        return {
            "source": "ops.public.ingest_log",
            "returned": len(rows),
            "table_filter": table_filter or None,
            "status_filter": status or None,
            "rows": rows,
        }

    async def get_ingest_checkpoints(self, table_filter: str | None = None) -> dict[str, Any]:
        sql = "SELECT * FROM ops.public.ingest_checkpoint LIMIT 100"
        rows = await asyncio.to_thread(self._query_sync, sql)
        if table_filter and table_filter.strip():
            needle = table_filter.strip().lower()
            rows = [
                row
                for row in rows
                if any(needle in str(v).lower() for v in row.values() if v is not None)
            ]
        return {
            "source": "ops.public.ingest_checkpoint",
            "returned": len(rows),
            "rows": rows,
        }
