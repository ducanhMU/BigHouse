"""Read-only OpenMetadata connector for the BigHouse Catalog Agent."""

from __future__ import annotations

from typing import Any
from urllib.parse import quote

import httpx

from chat.config import Settings


class OpenMetadataClient:
    """Async read-only client using the serving-catalog-bot token."""

    def __init__(self, settings: Settings) -> None:
        self._base_url = settings.openmetadata_url
        self._token = settings.openmetadata_token
        self._service = settings.lakehouse_trino_service
        self._timeout = settings.http_timeout_seconds
        self._client = httpx.AsyncClient(
            base_url=self._base_url,
            headers={
                "Authorization": f"Bearer {self._token}",
                "Accept": "application/json",
            },
            timeout=self._timeout,
        )

    async def aclose(self) -> None:
        await self._client.aclose()

    def _candidate_fqns(self, table_name: str) -> list[str]:
        cleaned = table_name.strip().strip("`").strip('"')
        if not cleaned:
            return []
        parts = cleaned.split(".")
        candidates = [cleaned]
        if len(parts) == 2:
            # e.g. gold.sales__orders_wide -> lakehouse_trino.iceberg.gold.sales__orders_wide
            candidates.insert(0, f"{self._service}.iceberg.{cleaned}")
        elif len(parts) == 3:
            # e.g. iceberg.gold.sales__orders_wide -> lakehouse_trino.iceberg.gold.sales__orders_wide
            candidates.insert(0, f"{self._service}.{cleaned}")
        return list(dict.fromkeys(candidates))

    @staticmethod
    def _format_tags(tags: list[dict[str, Any]] | None) -> list[str]:
        if not tags:
            return []
        return [str(t.get("tagFQN")) for t in tags if t.get("tagFQN")]

    async def _resolve_table_fqn(self, table_name: str) -> str | None:
        for fqn in self._candidate_fqns(table_name):
            encoded = quote(fqn, safe="")
            resp = await self._client.get(f"/api/v1/tables/name/{encoded}")
            if resp.status_code == 200:
                return resp.json().get("fullyQualifiedName") or fqn
        search = await self.search_tables(table_name, limit=5)
        tables = search.get("tables", [])
        needle = table_name.strip().lower().split(".")[-1]
        for t in tables:
            if str(t.get("name", "")).lower() == needle:
                return t.get("fully_qualified_name")
        if tables:
            return tables[0].get("fully_qualified_name")
        return None

    async def list_tables(self, schema_filter: str | None = None, limit: int = 40) -> dict[str, Any]:
        safe_limit = max(1, min(int(limit), 100))
        filt = (schema_filter or "").strip().lower()
        items: list[dict[str, Any]] = []
        after: str | None = None
        total_in_catalog = 0
        for _page in range(4):
            params: dict[str, Any] = {"limit": 100, "fields": "tags,owners"}
            if after:
                params["after"] = after
            resp = await self._client.get("/api/v1/tables", params=params)
            resp.raise_for_status()
            payload = resp.json()
            raw_tables = payload.get("data", [])
            paging = payload.get("paging") or {}
            total_in_catalog = paging.get("total", total_in_catalog or len(raw_tables))
            for t in raw_tables:
                fqn = str(t.get("fullyQualifiedName", ""))
                if filt and filt not in fqn.lower():
                    continue
                items.append(
                    {
                        "fully_qualified_name": fqn,
                        "name": t.get("name"),
                        "description": (t.get("description") or "")[:240],
                        "tags": self._format_tags(t.get("tags")),
                    }
                )
                if len(items) >= safe_limit:
                    break
            after = paging.get("after")
            if len(items) >= safe_limit or not after:
                break
        return {
            "total_in_catalog": total_in_catalog,
            "returned": len(items),
            "schema_filter": schema_filter or None,
            "tables": items,
        }

    async def search_tables(
        self,
        query: str,
        schema_filter: str | None = None,
        limit: int = 10,
    ) -> dict[str, Any]:
        q = (query or "").strip() or "*"
        safe_limit = max(1, min(int(limit), 25))
        resp = await self._client.get(
            "/api/v1/search/query",
            params={"q": q, "index": "table_search_index", "size": max(safe_limit * 2, 15)},
        )
        resp.raise_for_status()
        payload = resp.json()
        hits = payload.get("hits", {}).get("hits", [])
        filt = (schema_filter or "").strip().lower()
        results: list[dict[str, Any]] = []
        for hit in hits:
            src = hit.get("_source", {})
            fqn = str(src.get("fullyQualifiedName", ""))
            if filt and filt not in fqn.lower():
                continue
            cols = src.get("columns") or []
            results.append(
                {
                    "fully_qualified_name": fqn,
                    "name": src.get("name"),
                    "description": (src.get("description") or "")[:300],
                    "column_count": len(cols),
                    "sample_columns": [c.get("name") for c in cols[:10] if c.get("name")],
                    "tags": self._format_tags(src.get("tags")),
                }
            )
            if len(results) >= safe_limit:
                break
        return {
            "query": query,
            "total_hits": payload.get("hits", {}).get("total", {}).get("value", len(hits)),
            "returned": len(results),
            "tables": results,
        }

    async def get_table_details(self, table_name: str) -> dict[str, Any]:
        fqn = await self._resolve_table_fqn(table_name)
        if not fqn:
            return {"error": f"Không tìm thấy bảng khớp với '{table_name}' trong OpenMetadata."}
        encoded = quote(fqn, safe="")
        resp = await self._client.get(
            f"/api/v1/tables/name/{encoded}",
            params={"fields": "columns,tags,owners,tableConstraints,extension"},
        )
        if resp.status_code == 404:
            return {"error": f"Không tìm thấy bảng '{fqn}' trong OpenMetadata."}
        resp.raise_for_status()
        data = resp.json()
        columns = [
            {
                "name": col.get("name"),
                "data_type": col.get("dataTypeDisplay") or col.get("dataType"),
                "description": (col.get("description") or "")[:240],
                "tags": self._format_tags(col.get("tags")),
            }
            for col in (data.get("columns") or [])
        ]
        owners = [o.get("name") or o.get("displayName") for o in (data.get("owners") or [])]
        return {
            "fully_qualified_name": data.get("fullyQualifiedName"),
            "name": data.get("name"),
            "table_type": data.get("tableType"),
            "description": (data.get("description") or "")[:1200],
            "owners": owners,
            "tags": self._format_tags(data.get("tags")),
            "custom_properties": data.get("extension") or {},
            "column_count": len(columns),
            "columns": columns[:80],
        }

    async def get_table_lineage(
        self,
        table_name: str,
        upstream_depth: int = 3,
        downstream_depth: int = 2,
    ) -> dict[str, Any]:
        fqn = await self._resolve_table_fqn(table_name)
        if not fqn:
            return {"error": f"Không tìm thấy bảng khớp với '{table_name}' trong OpenMetadata."}
        up = max(0, min(int(upstream_depth), 5))
        down = max(0, min(int(downstream_depth), 5))
        encoded = quote(fqn, safe="")
        resp = await self._client.get(
            f"/api/v1/lineage/table/name/{encoded}",
            params={"upstreamDepth": up, "downstreamDepth": down},
        )
        if resp.status_code == 404:
            return {"error": f"Không tìm thấy lineage cho bảng '{fqn}'."}
        resp.raise_for_status()
        data = resp.json()

        id_to_fqn: dict[str, str] = {}
        entity = data.get("entity") or {}
        if entity.get("id"):
            id_to_fqn[entity["id"]] = entity.get("fullyQualifiedName") or entity.get("name") or fqn

        nodes: list[dict[str, str]] = []
        for node in data.get("nodes") or []:
            nid = node.get("id")
            nfqn = node.get("fullyQualifiedName") or node.get("name") or str(nid)
            if nid:
                id_to_fqn[nid] = nfqn
            nodes.append(
                {
                    "type": str(node.get("type", "")),
                    "fully_qualified_name": nfqn,
                }
            )

        def _fmt_edges(raw_edges: list[dict[str, Any]] | None) -> list[dict[str, str]]:
            out: list[dict[str, str]] = []
            for edge in raw_edges or []:
                src = id_to_fqn.get(edge.get("fromEntity", ""), str(edge.get("fromEntity", "")))
                dst = id_to_fqn.get(edge.get("toEntity", ""), str(edge.get("toEntity", "")))
                out.append({"from": src, "to": dst})
            return out

        upstream_edges = _fmt_edges(data.get("upstreamEdges"))
        downstream_edges = _fmt_edges(data.get("downstreamEdges"))
        return {
            "target": entity.get("fullyQualifiedName") or fqn,
            "upstream_depth": up,
            "downstream_depth": down,
            "node_count": len(nodes),
            "nodes": nodes[:50],
            "upstream_edges": upstream_edges[:60],
            "downstream_edges": downstream_edges[:60],
        }
