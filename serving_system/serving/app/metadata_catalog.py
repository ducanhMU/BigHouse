import uuid
from datetime import datetime, timezone
from typing import Any, Optional

import httpx
from psycopg.types.json import Jsonb
from psycopg_pool import ConnectionPool

from .config import settings
from .logging_setup import logger
from .metrics import METADATA_LINEAGE_EVENTS_TOTAL


class MetadataCatalog:
    """PostgreSQL governance/audit store + read-only OpenMetadata Data Consumer client."""

    def __init__(self) -> None:
        self.pool: Optional[ConnectionPool] = None

    def init(self) -> None:
        self.pool = ConnectionPool(conninfo=settings.postgres_dsn, min_size=1, max_size=8, open=True)
        with self.pool.connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    CREATE EXTENSION IF NOT EXISTS vector;

                    CREATE TABLE IF NOT EXISTS om_entities (
                        id UUID PRIMARY KEY,
                        fqn TEXT UNIQUE NOT NULL,
                        entity_type TEXT NOT NULL,
                        name TEXT NOT NULL,
                        display_name TEXT NOT NULL,
                        description TEXT DEFAULT '',
                        owner TEXT DEFAULT 'serving',
                        tags JSONB DEFAULT '[]'::jsonb,
                        properties JSONB DEFAULT '{}'::jsonb,
                        created_at TIMESTAMPTZ DEFAULT NOW(),
                        updated_at TIMESTAMPTZ DEFAULT NOW()
                    );

                    CREATE TABLE IF NOT EXISTS om_lineage (
                        id UUID PRIMARY KEY,
                        from_fqn TEXT NOT NULL,
                        to_fqn TEXT NOT NULL,
                        pipeline_fqn TEXT DEFAULT '',
                        edge_type TEXT DEFAULT 'derivesFrom',
                        metadata JSONB DEFAULT '{}'::jsonb,
                        created_at TIMESTAMPTZ DEFAULT NOW(),
                        UNIQUE(from_fqn, to_fqn, edge_type)
                    );

                    CREATE TABLE IF NOT EXISTS om_inference_audit (
                        id UUID PRIMARY KEY,
                        trace_id TEXT NOT NULL,
                        conversation_id TEXT NOT NULL,
                        model_fqn TEXT NOT NULL,
                        rag_mode TEXT NOT NULL,
                        user_role TEXT DEFAULT 'user',
                        agent_used TEXT DEFAULT 'auto',
                        retrieved_fqns JSONB DEFAULT '[]'::jsonb,
                        ttft_ms DOUBLE PRECISION DEFAULT 0,
                        total_ms DOUBLE PRECISION DEFAULT 0,
                        prompt_tokens INTEGER DEFAULT 0,
                        completion_tokens INTEGER DEFAULT 0,
                        cache_hit BOOLEAN DEFAULT FALSE,
                        status TEXT DEFAULT 'ok',
                        created_at TIMESTAMPTZ DEFAULT NOW()
                    );

                    ALTER TABLE om_inference_audit ADD COLUMN IF NOT EXISTS user_role TEXT DEFAULT 'user';
                    ALTER TABLE om_inference_audit ADD COLUMN IF NOT EXISTS agent_used TEXT DEFAULT 'auto';
                    """
                )
            conn.commit()
        self._seed_core_topology()

    def close(self) -> None:
        if self.pool:
            self.pool.close()

    def _seed_core_topology(self) -> None:
        core_entities = [
            {
                "fqn": "lakehouse.trino.gold",
                "entity_type": "table",
                "name": "iceberg.gold",
                "display_name": "Lakehouse Gold (Trino + Lakekeeper)",
                "description": "Curated Gold-layer Iceberg tables queried via Trino (user serving_user) and Superset.",
                "owner": "data-flow",
                "tags": ["Lakehouse.Gold", "Iceberg", "Trino"],
                "properties": {"catalog": "iceberg", "schema": "gold", "trino_host": settings.trino_host},
            },
            {
                "fqn": "openmetadata.catalog",
                "entity_type": "pipeline",
                "name": "openmetadata",
                "display_name": "OpenMetadata 2.1 Governance Catalog",
                "description": "Metadata & lineage source for Catalog Agent (Data Consumer bot).",
                "owner": "duc_anh",
                "tags": ["OpenMetadata", "Catalog"],
                "properties": {"url": settings.openmetadata_server_url},
            },
            {
                "fqn": "pgvector.serving.pixel_rag_patches",
                "entity_type": "table",
                "name": "pixel_rag_patches",
                "display_name": "PostgreSQL pgvector Dual-Vector Index",
                "description": "Hybrid vector table storing 768-dim semantic embeddings and 24-dim visual pixel descriptors.",
                "owner": "xuan_kien",
                "tags": ["PostgreSQL.pgvector", "RAG.Index"],
                "properties": {"semantic_dim": settings.embedding_dim, "visual_dim": 24},
            },
            {
                "fqn": "pipeline.pixel_rag_ingest",
                "entity_type": "pipeline",
                "name": "pixel_rag_ingest",
                "display_name": "Pixel RAG Tiling & VLM Indexing Pipeline",
                "description": "Renders PDFs, crops 2x2 pixel tiles, computes 24-dim color/edge vectors, runs Gemini Vision OCR/captioning, and indexes into pgvector.",
                "owner": "xuan_kien",
                "tags": ["Pipeline.ETL", "Multimodal", "PixelRAG"],
                "properties": {"vision_model": settings.gemini_chat_model, "embed_model": settings.gemini_embed_model},
            },
            {
                "fqn": "pipeline.lakehouse_to_serving_sync",
                "entity_type": "pipeline",
                "name": "lakehouse_to_serving_sync",
                "display_name": "Lakehouse Gold -> Serving Sync Pipeline",
                "description": "Reads Gold-layer tables from Trino/Lakekeeper via Airflow webhook and indexes summaries into pgvector.",
                "owner": "xuan_kien",
                "tags": ["Pipeline.ETL", "Lakehouse.Gold", "AirflowTriggered"],
                "properties": {"warehouse": settings.lakekeeper_warehouse, "lakekeeper": settings.lakekeeper_catalog_uri},
            },
            {
                "fqn": f"mlmodel.{settings.gemini_chat_model}",
                "entity_type": "mlmodel",
                "name": settings.gemini_chat_model,
                "display_name": f"Multi-Agent Gemini Gateway ({settings.gemini_chat_model})",
                "description": "Role-based multi-agent (Catalog / Ops / Data) & Pixel RAG serving endpoint.",
                "owner": "xuan_kien",
                "tags": ["LLM.Serving", "MultiAgent", "GoogleGenAI"],
                "properties": {"provider": "google-genai", "endpoint": "/api/chat/stream"},
            },
        ]
        for entity in core_entities:
            self.upsert_entity(**entity)

        core_edges = [
            ("lakehouse.trino.gold", "pipeline.lakehouse_to_serving_sync", "pipeline.lakehouse_to_serving_sync", "feeds"),
            ("pipeline.lakehouse_to_serving_sync", "pgvector.serving.pixel_rag_patches", "pipeline.lakehouse_to_serving_sync", "indexesInto"),
            ("pipeline.pixel_rag_ingest", "pgvector.serving.pixel_rag_patches", "pipeline.pixel_rag_ingest", "indexesInto"),
            ("pgvector.serving.pixel_rag_patches", f"mlmodel.{settings.gemini_chat_model}", "pipeline.pixel_rag_ingest", "grounds"),
            ("openmetadata.catalog", f"mlmodel.{settings.gemini_chat_model}", "openmetadata.catalog", "governs"),
        ]
        for src, dst, pipe, etype in core_edges:
            self.add_lineage(src, dst, pipe, etype)

    def upsert_entity(
        self,
        fqn: str,
        entity_type: str,
        name: str,
        display_name: str,
        description: str = "",
        owner: str = "serving",
        tags: Optional[list[str]] = None,
        properties: Optional[dict[str, Any]] = None,
    ) -> dict[str, Any]:
        if not self.pool:
            return {}
        entity_id = str(uuid.uuid5(uuid.NAMESPACE_DNS, fqn))
        with self.pool.connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO om_entities (id, fqn, entity_type, name, display_name, description, owner, tags, properties)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (fqn) DO UPDATE SET
                        display_name = EXCLUDED.display_name,
                        description = EXCLUDED.description,
                        tags = EXCLUDED.tags,
                        properties = EXCLUDED.properties,
                        updated_at = NOW()
                    RETURNING id, fqn, entity_type, name, display_name, description, owner, tags, properties, created_at, updated_at
                    """,
                    (
                        entity_id,
                        fqn,
                        entity_type,
                        name,
                        display_name,
                        description,
                        owner,
                        Jsonb(tags or []),
                        Jsonb(properties or {}),
                    ),
                )
                row = cur.fetchone()
            conn.commit()
        METADATA_LINEAGE_EVENTS_TOTAL.labels(event_type="entity_upsert").inc()
        return self._row_to_entity(row) if row else {}

    def add_lineage(
        self,
        from_fqn: str,
        to_fqn: str,
        pipeline_fqn: str = "",
        edge_type: str = "derivesFrom",
        metadata: Optional[dict[str, Any]] = None,
    ) -> None:
        if not self.pool:
            return
        edge_id = str(uuid.uuid4())
        with self.pool.connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO om_lineage (id, from_fqn, to_fqn, pipeline_fqn, edge_type, metadata)
                    VALUES (%s, %s, %s, %s, %s, %s)
                    ON CONFLICT (from_fqn, to_fqn, edge_type) DO UPDATE SET
                        metadata = EXCLUDED.metadata
                    """,
                    (edge_id, from_fqn, to_fqn, pipeline_fqn, edge_type, Jsonb(metadata or {})),
                )
            conn.commit()
        METADATA_LINEAGE_EVENTS_TOTAL.labels(event_type="lineage_edge").inc()

    def register_document_lineage(self, doc_id: str, filename: str, media_type: str, patches_count: int, asset_uri: str) -> str:
        doc_fqn = f"serving.pixel_rag.{doc_id}"
        self.upsert_entity(
            fqn=doc_fqn,
            entity_type="document",
            name=filename,
            display_name=filename,
            description=f"Ingested {media_type} asset stored at {asset_uri} ({patches_count} indexed tiles/chunks).",
            tags=["PixelRAG", f"Media.{media_type}", "Indexed"],
            properties={"doc_id": doc_id, "media_type": media_type, "patches_count": patches_count, "asset_uri": asset_uri},
        )
        self.add_lineage(doc_fqn, "pipeline.pixel_rag_ingest", "pipeline.pixel_rag_ingest", "ingestedBy", {"patches": patches_count})
        self.add_lineage(doc_fqn, "pgvector.serving.pixel_rag_patches", "pipeline.pixel_rag_ingest", "indexedInto", {"patches": patches_count})
        return doc_fqn

    def delete_document_entity(self, doc_id: str) -> None:
        if not self.pool:
            return
        doc_fqn = f"serving.pixel_rag.{doc_id}"
        with self.pool.connection() as conn:
            with conn.cursor() as cur:
                cur.execute("DELETE FROM om_lineage WHERE from_fqn = %s OR to_fqn = %s", (doc_fqn, doc_fqn))
                cur.execute("DELETE FROM om_entities WHERE fqn = %s", (doc_fqn,))
            conn.commit()

    def log_inference_audit(
        self,
        trace_id: str,
        conversation_id: str,
        model_name: str,
        rag_mode: str,
        retrieved_fqns: list[str],
        ttft_ms: float,
        total_ms: float,
        prompt_tokens: int,
        completion_tokens: int,
        cache_hit: bool,
        status: str = "ok",
        user_role: str = "user",
        agent_used: str = "auto",
    ) -> None:
        if not self.pool:
            return
        audit_id = str(uuid.uuid4())
        model_fqn = f"mlmodel.{model_name}"
        with self.pool.connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO om_inference_audit (
                        id, trace_id, conversation_id, model_fqn, rag_mode, user_role, agent_used,
                        retrieved_fqns, ttft_ms, total_ms, prompt_tokens, completion_tokens, cache_hit, status
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    """,
                    (
                        audit_id,
                        trace_id,
                        conversation_id,
                        model_fqn,
                        rag_mode,
                        user_role,
                        agent_used,
                        Jsonb(retrieved_fqns),
                        ttft_ms,
                        total_ms,
                        prompt_tokens,
                        completion_tokens,
                        cache_hit,
                        status,
                    ),
                )
            conn.commit()
        METADATA_LINEAGE_EVENTS_TOTAL.labels(event_type="inference_audit").inc()

    def list_entities(self, entity_type: Optional[str] = None, query: Optional[str] = None) -> list[dict[str, Any]]:
        if not self.pool:
            return []
        sql = "SELECT id, fqn, entity_type, name, display_name, description, owner, tags, properties, created_at, updated_at FROM om_entities"
        clauses = []
        params: list[Any] = []
        if entity_type:
            clauses.append("entity_type = %s")
            params.append(entity_type)
        if query:
            clauses.append("(fqn ILIKE %s OR display_name ILIKE %s OR description ILIKE %s)")
            like = f"%{query}%"
            params.extend([like, like, like])
        if clauses:
            sql += " WHERE " + " AND ".join(clauses)
        sql += " ORDER BY updated_at DESC LIMIT 200"

        with self.pool.connection() as conn:
            with conn.cursor() as cur:
                cur.execute(sql, params)
                rows = cur.fetchall()
        return [self._row_to_entity(r) for r in rows]

    def get_lineage_graph(self) -> dict[str, Any]:
        if not self.pool:
            return {"nodes": [], "edges": []}
        with self.pool.connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT id, fqn, entity_type, name, display_name, description, owner, tags, properties, created_at, updated_at FROM om_entities ORDER BY created_at ASC LIMIT 200"
                )
                entities = [self._row_to_entity(r) for r in cur.fetchall()]
                cur.execute("SELECT id, from_fqn, to_fqn, pipeline_fqn, edge_type, metadata, created_at FROM om_lineage")
                edges = [
                    {
                        "id": str(r[0]),
                        "from_fqn": r[1],
                        "to_fqn": r[2],
                        "pipeline_fqn": r[3],
                        "edge_type": r[4],
                        "metadata": r[5] or {},
                        "created_at": r[6].isoformat() if r[6] else None,
                    }
                    for r in cur.fetchall()
                ]
        return {"nodes": entities, "edges": edges}

    def list_recent_audits(self, limit: int = 30) -> list[dict[str, Any]]:
        if not self.pool:
            return []
        with self.pool.connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT id, trace_id, conversation_id, model_fqn, rag_mode, user_role, agent_used, retrieved_fqns,
                           ttft_ms, total_ms, prompt_tokens, completion_tokens, cache_hit, status, created_at
                    FROM om_inference_audit ORDER BY created_at DESC LIMIT %s
                    """,
                    (limit,),
                )
                rows = cur.fetchall()
        return [
            {
                "id": str(r[0]),
                "trace_id": r[1],
                "conversation_id": r[2],
                "model_fqn": r[3],
                "rag_mode": r[4],
                "user_role": r[5] or "user",
                "agent_used": r[6] or "auto",
                "retrieved_fqns": r[7] or [],
                "ttft_ms": round(float(r[8] or 0), 1),
                "total_ms": round(float(r[9] or 0), 1),
                "prompt_tokens": r[10],
                "completion_tokens": r[11],
                "cache_hit": bool(r[12]),
                "status": r[13],
                "created_at": r[14].isoformat() if r[14] else datetime.now(timezone.utc).isoformat(),
            }
            for r in rows
        ]

    # --- Read-Only OpenMetadata REST Client (Data Consumer bot) ---
    def _om_headers(self) -> dict[str, str]:
        headers = {"Content-Type": "application/json"}
        if settings.openmetadata_serving_bot_token:
            headers["Authorization"] = f"Bearer {settings.openmetadata_serving_bot_token}"
        return headers

    def check_openmetadata_health(self) -> bool:
        if not settings.openmetadata_server_url:
            return False
        try:
            with httpx.Client(timeout=2.5) as client:
                r = client.get(f"{settings.openmetadata_server_url.rstrip('/')}/api/v1/system/version", headers=self._om_headers())
                return r.status_code in (200, 401)
        except Exception:
            return False

    def search_openmetadata_tables(self, query: str = "*", limit: int = 15) -> dict[str, Any]:
        base = settings.openmetadata_server_url.rstrip("/")
        if not base:
            return {"error": "OPENMETADATA_SERVER_URL not configured"}
        if not settings.openmetadata_serving_bot_token:
            return {
                "warning": "OPENMETADATA_SERVING_BOT_TOKEN chưa được cấu hình (tạo bot serving-catalog-bot role Data Consumer trên UI OpenMetadata).",
                "tables": [],
            }
        try:
            with httpx.Client(timeout=8.0) as client:
                r = client.get(
                    f"{base}/api/v1/search/query",
                    params={"q": query or "*", "index": "table_search_index", "from": 0, "size": limit},
                    headers=self._om_headers(),
                )
                if r.status_code != 200:
                    return {"error": f"OpenMetadata HTTP {r.status_code}: {r.text[:300]}"}
                hits = r.json().get("hits", {}).get("hits", [])
                results = []
                for h in hits:
                    src = h.get("_source", {})
                    results.append(
                        {
                            "fqn": src.get("fullyQualifiedName"),
                            "name": src.get("name"),
                            "displayName": src.get("displayName"),
                            "description": src.get("description", ""),
                            "databaseSchema": (src.get("databaseSchema") or {}).get("name"),
                            "tags": [t.get("tagFQN") for t in src.get("tags", [])],
                            "columns": [c.get("name") for c in (src.get("columns") or [])[:15]],
                        }
                    )
                return {"query": query, "count": len(results), "tables": results}
        except Exception as exc:
            return {"error": str(exc)}

    def get_openmetadata_table_detail(self, fqn: str) -> dict[str, Any]:
        base = settings.openmetadata_server_url.rstrip("/")
        if not settings.openmetadata_serving_bot_token:
            return {"error": "OPENMETADATA_SERVING_BOT_TOKEN chưa được cấu hình"}
        try:
            with httpx.Client(timeout=8.0) as client:
                r = client.get(
                    f"{base}/api/v1/tables/name/{fqn}",
                    params={"fields": "columns,tags,owners,tableConstraints"},
                    headers=self._om_headers(),
                )
                if r.status_code != 200:
                    return {"error": f"OpenMetadata HTTP {r.status_code}: {r.text[:300]}"}
                d = r.json()
                return {
                    "fqn": d.get("fullyQualifiedName"),
                    "description": d.get("description", ""),
                    "tags": [t.get("tagFQN") for t in d.get("tags", [])],
                    "owners": [o.get("displayName") or o.get("name") for o in d.get("owners", [])],
                    "columns": [
                        {
                            "name": c.get("name"),
                            "dataType": c.get("dataType"),
                            "description": c.get("description", ""),
                        }
                        for c in d.get("columns", [])
                    ],
                }
        except Exception as exc:
            return {"error": str(exc)}

    def get_openmetadata_lineage(self, fqn: str, upstream_depth: int = 2, downstream_depth: int = 2) -> dict[str, Any]:
        base = settings.openmetadata_server_url.rstrip("/")
        if not settings.openmetadata_serving_bot_token:
            return {"error": "OPENMETADATA_SERVING_BOT_TOKEN chưa được cấu hình"}
        try:
            with httpx.Client(timeout=8.0) as client:
                r = client.get(
                    f"{base}/api/v1/lineage/table/name/{fqn}",
                    params={"upstreamDepth": upstream_depth, "downstreamDepth": downstream_depth},
                    headers=self._om_headers(),
                )
                if r.status_code != 200:
                    return {"error": f"OpenMetadata HTTP {r.status_code}: {r.text[:300]}"}
                data = r.json()
                nodes = [
                    {
                        "id": n.get("id"),
                        "fqn": n.get("fullyQualifiedName"),
                        "type": n.get("type"),
                        "description": n.get("description", ""),
                    }
                    for n in data.get("nodes", [])
                ]
                edges = [
                    {"from": e.get("fromEntity"), "to": e.get("toEntity")}
                    for e in data.get("upstreamEdges", []) + data.get("downstreamEdges", [])
                ]
                return {"entity": fqn, "nodes": nodes, "edges": edges}
        except Exception as exc:
            return {"error": str(exc)}

    def health_check(self) -> bool:
        if not self.pool:
            return False
        try:
            with self.pool.connection() as conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT 1")
            return True
        except Exception:
            return False

    @staticmethod
    def _row_to_entity(row: tuple) -> dict[str, Any]:
        return {
            "id": str(row[0]),
            "fqn": row[1],
            "entityType": row[2],
            "name": row[3],
            "displayName": row[4],
            "description": row[5],
            "owner": {"name": row[6], "type": "team"},
            "tags": [{"tagFQN": t} for t in (row[7] or [])],
            "properties": row[8] or {},
            "updatedAt": row[10].isoformat() if row[10] else None,
        }


metadata_catalog = MetadataCatalog()

