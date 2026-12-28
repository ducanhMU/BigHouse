"""PostgreSQL pgvector Hybrid RAG store (vector cosine + tsvector RRF) + audit log."""

from __future__ import annotations

import asyncio
import logging
from typing import Any

from google import genai
from google.genai import types
import psycopg
from psycopg.rows import dict_row

from chat.config import Settings

EMBED_DIM = 768
LOGGER = logging.getLogger(__name__)

SCHEMA_SQL = f"""
CREATE EXTENSION IF NOT EXISTS vector;

CREATE TABLE IF NOT EXISTS kb_documents (
    doc_id TEXT PRIMARY KEY,
    source_type TEXT NOT NULL,
    title TEXT NOT NULL,
    content TEXT NOT NULL,
    metadata JSONB NOT NULL DEFAULT '{{}}'::jsonb,
    content_hash TEXT NOT NULL,
    embedding vector({EMBED_DIM}) NOT NULL,
    tsv tsvector GENERATED ALWAYS AS (
        to_tsvector('simple', coalesce(title, '') || ' ' || coalesce(content, ''))
    ) STORED,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_kb_documents_tsv ON kb_documents USING gin(tsv);
CREATE INDEX IF NOT EXISTS idx_kb_documents_emb ON kb_documents USING hnsw (embedding vector_cosine_ops);

CREATE TABLE IF NOT EXISTS product_embeddings (
    product_key TEXT PRIMARY KEY,
    markets TEXT,
    category_l1 TEXT,
    category_l2 TEXT,
    price_usd DOUBLE PRECISION,
    avg_rating DOUBLE PRECISION,
    n_reviews BIGINT,
    doc_text TEXT NOT NULL,
    doc_hash TEXT NOT NULL,
    embedding vector({EMBED_DIM}) NOT NULL,
    tsv tsvector GENERATED ALWAYS AS (
        to_tsvector('simple', coalesce(category_l1, '') || ' ' || coalesce(category_l2, '') || ' ' || coalesce(doc_text, ''))
    ) STORED,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_product_embeddings_tsv ON product_embeddings USING gin(tsv);
CREATE INDEX IF NOT EXISTS idx_product_embeddings_emb ON product_embeddings USING hnsw (embedding vector_cosine_ops);

CREATE TABLE IF NOT EXISTS chat_audit_log (
    id BIGSERIAL PRIMARY KEY,
    username TEXT,
    mode TEXT NOT NULL,
    model TEXT NOT NULL,
    tools_used TEXT[] NOT NULL DEFAULT '{{}}',
    ttft_ms INTEGER,
    output_tokens INTEGER,
    status TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
"""


def vector_literal(vec: list[float]) -> str:
    return "[" + ",".join(f"{float(x):.6f}" for x in vec) + "]"


class PgVectorRAGClient:
    """Async wrapper around PostgreSQL pgvector hybrid search & audit logging."""

    def __init__(self, settings: Settings) -> None:
        self._dsn = (
            f"host={settings.pg_host} port={settings.pg_port} dbname={settings.pg_db} "
            f"user={settings.pg_user} password={settings.pg_password} connect_timeout=5"
        )
        self._api_key = settings.gemini_api_key
        self._embed_model = settings.gemini_embed_model

    def _connect(self) -> psycopg.Connection[dict[str, Any]]:
        return psycopg.connect(self._dsn, row_factory=dict_row, autocommit=True)

    def ensure_schema_sync(self) -> None:
        with self._connect() as conn:
            conn.execute(SCHEMA_SQL)

    def _embed_query_sync(self, text: str) -> list[float]:
        client = genai.Client(api_key=self._api_key, vertexai=False)
        res = client.models.embed_content(
            model=self._embed_model,
            contents=[text.strip()[:2000]],
            config=types.EmbedContentConfig(output_dimensionality=EMBED_DIM),
        )
        return list(res.embeddings[0].values)

    def _try_embed_query_sync(self, text: str) -> str | None:
        try:
            return vector_literal(self._embed_query_sync(text))
        except Exception as exc:
            LOGGER.warning("pgvector embed fallback to lexical search: %s", type(exc).__name__)
            return None

    def _stats_sync(self) -> dict[str, int]:
        with self._connect() as conn:
            kb = conn.execute("SELECT count(*) AS c FROM kb_documents").fetchone()["c"]
            prod = conn.execute("SELECT count(*) AS c FROM product_embeddings").fetchone()["c"]
            return {"kb_documents": int(kb), "product_embeddings": int(prod)}

    async def get_stats(self) -> dict[str, int]:
        return await asyncio.to_thread(self._stats_sync)

    def _search_knowledge_sync(self, query: str, limit: int) -> dict[str, Any]:
        safe_limit = max(1, min(int(limit), 12))
        q_clean = (query or "").strip()
        if not q_clean:
            return {"error": "query là bắt buộc."}
        qvec = self._try_embed_query_sync(q_clean)
        if qvec is not None:
            sql = """
            WITH vec AS (
                SELECT doc_id, row_number() OVER (ORDER BY embedding <=> %s::vector) AS rnk
                FROM kb_documents
                ORDER BY embedding <=> %s::vector
                LIMIT 25
            ),
            lex AS (
                SELECT doc_id, row_number() OVER (ORDER BY ts_rank_cd(tsv, plainto_tsquery('simple', %s)) DESC) AS rnk
                FROM kb_documents
                WHERE tsv @@ plainto_tsquery('simple', %s)
                LIMIT 25
            ),
            fused AS (
                SELECT coalesce(vec.doc_id, lex.doc_id) AS doc_id,
                       coalesce(1.0 / (60 + vec.rnk), 0.0) + coalesce(1.0 / (60 + lex.rnk), 0.0) AS rrf_score
                FROM vec FULL OUTER JOIN lex ON vec.doc_id = lex.doc_id
                ORDER BY rrf_score DESC
                LIMIT %s
            )
            SELECT k.doc_id, k.source_type, k.title, left(k.content, 900) AS content,
                   k.metadata, round(f.rrf_score::numeric, 5) AS score
            FROM fused f
            JOIN kb_documents k ON k.doc_id = f.doc_id
            ORDER BY f.rrf_score DESC;
            """
            params: tuple[Any, ...] = (qvec, qvec, q_clean, q_clean, safe_limit)
            source = "pgvector.kb_documents (Hybrid RRF)"
        else:
            sql = """
            SELECT doc_id, source_type, title, left(content, 900) AS content,
                   metadata, round(ts_rank_cd(tsv, websearch_to_tsquery('simple', %s))::numeric, 5) AS score
            FROM kb_documents
            WHERE tsv @@ websearch_to_tsquery('simple', %s)
               OR title ILIKE %s OR content ILIKE %s
            ORDER BY ts_rank_cd(tsv, websearch_to_tsquery('simple', %s)) DESC, updated_at DESC
            LIMIT %s;
            """
            like_q = f"%{q_clean[:60]}%"
            params = (q_clean, q_clean, like_q, like_q, q_clean, safe_limit)
            source = "pgvector.kb_documents (Lexical fallback)"

        with self._connect() as conn:
            rows = conn.execute(sql, params).fetchall()
        for r in rows:
            if r.get("score") is not None:
                r["score"] = float(r["score"])
        return {
            "source": source,
            "query": q_clean,
            "returned": len(rows),
            "documents": rows,
        }

    async def search_knowledge(self, query: str, limit: int = 6) -> dict[str, Any]:
        return await asyncio.to_thread(self._search_knowledge_sync, query, limit)

    def _search_products_sync(
        self,
        query: str,
        max_price_usd: float | None,
        min_rating: float | None,
        market: str | None,
        limit: int,
    ) -> dict[str, Any]:
        safe_limit = max(1, min(int(limit), 15))
        q_clean = (query or "").strip()
        if not q_clean:
            return {"error": "query là bắt buộc."}
        qvec = self._try_embed_query_sync(q_clean)
        clauses = ["1=1"]
        filter_params: list[Any] = []
        if max_price_usd is not None:
            clauses.append("price_usd <= %s")
            filter_params.append(float(max_price_usd))
        if min_rating is not None:
            clauses.append("avg_rating >= %s")
            filter_params.append(float(min_rating))
        if market and market.strip():
            clauses.append("markets ILIKE %s")
            filter_params.append(f"%{market.strip().upper()}%")
        where = " AND ".join(clauses)

        if qvec is not None:
            sql = f"""
            WITH vec AS (
                SELECT product_key, row_number() OVER (ORDER BY embedding <=> %s::vector) AS rnk
                FROM product_embeddings
                WHERE {where}
                ORDER BY embedding <=> %s::vector
                LIMIT 40
            ),
            lex AS (
                SELECT product_key, row_number() OVER (ORDER BY ts_rank_cd(tsv, plainto_tsquery('simple', %s)) DESC) AS rnk
                FROM product_embeddings
                WHERE ({where}) AND tsv @@ plainto_tsquery('simple', %s)
                LIMIT 40
            ),
            fused AS (
                SELECT coalesce(vec.product_key, lex.product_key) AS product_key,
                       coalesce(1.0 / (60 + vec.rnk), 0.0) + coalesce(1.0 / (60 + lex.rnk), 0.0) AS rrf_score
                FROM vec FULL OUTER JOIN lex ON vec.product_key = lex.product_key
                ORDER BY rrf_score DESC
                LIMIT %s
            )
            SELECT p.product_key, p.markets, p.category_l1, p.category_l2,
                   p.price_usd, p.avg_rating, p.n_reviews, left(p.doc_text, 420) AS doc_text,
                   round(f.rrf_score::numeric, 5) AS score
            FROM fused f
            JOIN product_embeddings p ON p.product_key = f.product_key
            ORDER BY f.rrf_score DESC;
            """
            params = [qvec, *filter_params, qvec, q_clean, *filter_params, q_clean, safe_limit]
            source = "pgvector.product_embeddings (Hybrid RRF)"
            with self._connect() as conn:
                rows = conn.execute(sql, params).fetchall()
        else:
            # Lexical OR-token fallback when embedding API quota is exhausted.
            tokens = [tok for tok in q_clean.replace("(", " ").replace(")", " ").split() if len(tok) >= 2][:6]
            or_query = " OR ".join(tokens) if tokens else q_clean
            sql_lex = f"""
            SELECT product_key, markets, category_l1, category_l2,
                   price_usd, avg_rating, n_reviews, left(doc_text, 420) AS doc_text,
                   round(ts_rank_cd(tsv, websearch_to_tsquery('simple', %s))::numeric, 5) AS score
            FROM product_embeddings
            WHERE ({where}) AND tsv @@ websearch_to_tsquery('simple', %s)
            ORDER BY score DESC, coalesce(n_reviews, 0) DESC
            LIMIT %s;
            """
            with self._connect() as conn:
                rows = conn.execute(sql_lex, [or_query, *filter_params, or_query, safe_limit]).fetchall()
                if not rows:
                    # Cross-lingual filter fallback so strict price/rating/market queries still return top candidates.
                    sql_filter = f"""
                    SELECT product_key, markets, category_l1, category_l2,
                           price_usd, avg_rating, n_reviews, left(doc_text, 420) AS doc_text,
                           0.0 AS score
                    FROM product_embeddings
                    WHERE {where}
                    ORDER BY coalesce(avg_rating, 0) DESC, coalesce(n_reviews, 0) DESC
                    LIMIT %s;
                    """
                    rows = conn.execute(sql_filter, [*filter_params, safe_limit]).fetchall()
            source = "pgvector.product_embeddings (Lexical fallback)"

        for r in rows:
            if r.get("score") is not None:
                r["score"] = float(r["score"])
        return {
            "source": source,
            "query": q_clean,
            "filters": {"max_price_usd": max_price_usd, "min_rating": min_rating, "market": market},
            "returned": len(rows),
            "products": rows,
        }

    async def search_products(
        self,
        query: str,
        max_price_usd: float | None = None,
        min_rating: float | None = None,
        market: str | None = None,
        limit: int = 8,
    ) -> dict[str, Any]:
        return await asyncio.to_thread(
            self._search_products_sync, query, max_price_usd, min_rating, market, limit
        )

    def _record_audit_sync(
        self,
        username: str | None,
        mode: str,
        model: str,
        tools_used: list[str],
        ttft_ms: int | None,
        output_tokens: int | None,
        status: str,
    ) -> None:
        try:
            with self._connect() as conn:
                conn.execute(
                    "INSERT INTO chat_audit_log (username, mode, model, tools_used, ttft_ms, output_tokens, status) "
                    "VALUES (%s, %s, %s, %s, %s, %s, %s)",
                    (username, mode, model, tools_used, ttft_ms, output_tokens, status),
                )
        except Exception:
            pass

    async def record_audit(
        self,
        username: str | None,
        mode: str,
        model: str,
        tools_used: list[str],
        ttft_ms: int | None,
        output_tokens: int | None,
        status: str,
    ) -> None:
        await asyncio.to_thread(
            self._record_audit_sync, username, mode, model, tools_used, ttft_ms, output_tokens, status
        )
