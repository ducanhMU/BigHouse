"""Read-only Prometheus connector for BigHouse Ops Agent (fixed safe PromQL queries)."""

from __future__ import annotations

from typing import Any

import httpx

from chat.config import Settings


class PrometheusClient:
    """Async read-only Prometheus HTTP API client on the internal lakehouse network."""

    def __init__(self, settings: Settings) -> None:
        self._client = httpx.AsyncClient(
            base_url=settings.prometheus_url,
            headers={"Accept": "application/json"},
            timeout=settings.http_timeout_seconds,
        )

    async def aclose(self) -> None:
        await self._client.aclose()

    async def _query(self, expr: str) -> list[dict[str, Any]]:
        resp = await self._client.get("/api/v1/query", params={"query": expr})
        resp.raise_for_status()
        payload = resp.json()
        if payload.get("status") != "success":
            return []
        return payload.get("data", {}).get("result", [])

    async def cluster_health(self) -> dict[str, Any]:
        up_rows = await self._query("up")
        targets = [
            {
                "job": r.get("metric", {}).get("job"),
                "instance": r.get("metric", {}).get("instance"),
                "up": str(r.get("value", [None, "0"])[1]) == "1",
            }
            for r in up_rows
        ]
        trino_running = await self._query("trino_execution_name_QueryManager_RunningQueries")
        mem_ratio = await self._query("1 - (node_memory_MemAvailable_bytes / node_memory_MemTotal_bytes)")
        down = [t for t in targets if not t["up"]]
        return {
            "total_targets": len(targets),
            "up_count": len(targets) - len(down),
            "down_targets": down,
            "targets": targets,
            "trino_running_queries": int(float(trino_running[0]["value"][1])) if trino_running else None,
            "host_memory_used_pct": round(float(mem_ratio[0]["value"][1]) * 100, 1) if mem_ratio else None,
        }

    async def resource_metrics(self, service_filter: str | None = None, limit: int = 12) -> dict[str, Any]:
        safe_limit = max(1, min(int(limit), 30))
        mem_rows = await self._query('container_memory_working_set_bytes{name!=""}')
        cpu_rows = await self._query('rate(container_cpu_usage_seconds_total{name!=""}[5m]) * 100')

        mem_map: dict[str, float] = {}
        for r in mem_rows:
            name = str(r.get("metric", {}).get("name", ""))
            if name:
                mem_map[name] = round(float(r.get("value", [0, 0])[1]) / (1024 * 1024), 1)
        cpu_map: dict[str, float] = {}
        for r in cpu_rows:
            name = str(r.get("metric", {}).get("name", ""))
            if name:
                cpu_map[name] = round(float(r.get("value", [0, 0])[1]), 2)

        filt = (service_filter or "").strip().lower()
        names = [n for n in sorted(mem_map.keys()) if not filt or filt in n.lower()]
        containers = [
            {"container": n, "memory_mb": mem_map.get(n, 0.0), "cpu_pct_5m": cpu_map.get(n, 0.0)}
            for n in names
        ]
        containers.sort(key=lambda x: x["memory_mb"], reverse=True)
        return {
            "service_filter": service_filter or None,
            "total_matched": len(containers),
            "top_containers": containers[:safe_limit],
        }
