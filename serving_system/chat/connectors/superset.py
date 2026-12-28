"""Read-only Superset REST API connector for approved BigHouse BI dashboards & charts."""

from __future__ import annotations

import asyncio
from time import monotonic
from typing import Any

import httpx

from chat.config import Settings


class SupersetClient:
    """Async read-only Superset API client using the Gamma serving_user account."""

    def __init__(self, settings: Settings) -> None:
        self._user = settings.superset_user
        self._password = settings.superset_password
        self._token = ""
        self._token_expires_at = 0.0
        self._lock = asyncio.Lock()
        self._client = httpx.AsyncClient(
            base_url=settings.superset_url,
            headers={"Accept": "application/json"},
            timeout=max(settings.http_timeout_seconds, 15.0),
            follow_redirects=True,
        )

    async def aclose(self) -> None:
        await self._client.aclose()

    async def _ensure_token(self, force: bool = False) -> str:
        async with self._lock:
            if not force and self._token and monotonic() < self._token_expires_at:
                return self._token
            resp = await self._client.post(
                "/api/v1/security/login",
                json={"username": self._user, "password": self._password, "provider": "db"},
            )
            resp.raise_for_status()
            token = resp.json().get("access_token", "")
            if not token:
                raise RuntimeError("Superset login did not return access_token")
            self._token = token
            self._token_expires_at = monotonic() + 600.0
            return self._token

    async def _get(self, path: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        token = await self._ensure_token()
        resp = await self._client.get(path, params=params, headers={"Authorization": f"Bearer {token}"})
        if resp.status_code == 401:
            token = await self._ensure_token(force=True)
            resp = await self._client.get(path, params=params, headers={"Authorization": f"Bearer {token}"})
        resp.raise_for_status()
        return resp.json()

    async def list_dashboards(self) -> dict[str, Any]:
        data = await self._get("/api/v1/dashboard/", params={"q": "(page_size:50)"})
        items = [
            {
                "id": d.get("id"),
                "title": d.get("dashboard_title"),
                "published": d.get("published"),
                "url": d.get("url"),
            }
            for d in data.get("result", [])
        ]
        return {"count": data.get("count", len(items)), "dashboards": items}

    async def list_charts(self, keyword: str | None = None, limit: int = 30) -> dict[str, Any]:
        safe_limit = max(1, min(int(limit), 100))
        data = await self._get("/api/v1/chart/", params={"q": "(page_size:100)"})
        kw = (keyword or "").strip().lower()
        charts = []
        for c in data.get("result", []):
            name = str(c.get("slice_name") or "")
            ds = str(c.get("datasource_name_text") or "")
            if kw and kw not in name.lower() and kw not in ds.lower():
                continue
            charts.append(
                {
                    "id": c.get("id"),
                    "name": name,
                    "viz_type": c.get("viz_type"),
                    "dataset": ds,
                }
            )
            if len(charts) >= safe_limit:
                break
        return {"total_available": data.get("count", 0), "returned": len(charts), "charts": charts}

    async def get_chart_data(self, chart_id: int, max_rows: int = 30) -> dict[str, Any]:
        cid = int(chart_id)
        safe_rows = max(1, min(int(max_rows), 60))
        # Trailing slash avoids Superset redirect dropping auth header.
        data = await self._get(f"/api/v1/chart/{cid}/data/")
        results = data.get("result") or []
        if not results:
            return {"error": f"Chart {cid} không trả về dữ liệu."}
        first = results[0]
        rows = (first.get("data") or [])[:safe_rows]
        payload: dict[str, Any] = {
            "chart_id": cid,
            "status": first.get("status"),
            "rowcount_total": first.get("rowcount"),
            "returned": len(rows),
            "query": str(first.get("query") or "")[:600],
            "columns": first.get("colnames") or [],
            "data": rows,
        }
        if first.get("error"):
            payload["error"] = first.get("error")
        return payload
