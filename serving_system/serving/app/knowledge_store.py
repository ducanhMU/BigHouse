import json
import time
import uuid
from typing import Any

import fitz  # PyMuPDF
from psycopg.types.json import Jsonb

from .config import settings
from .gemini_client import gemini_service
from .logging_setup import logger
from .metadata_catalog import metadata_catalog
from .metrics import (
    RAG_CORPUS_CHUNKS,
    RAG_CORPUS_DOCUMENTS,
    RAG_INGESTION_DURATION,
    RAG_INGESTIONS_TOTAL,
    RAG_RETRIEVAL_DURATION,
    RAG_SIMILARITY_SCORE,
)


class HybridKnowledgeStore:
    """PostgreSQL pgvector (EM halfvec) + Fuzzy Lexical (tsvector + pg_trgm) + RRF Hybrid RAG store."""

    def ensure_schema(self) -> None:
        pool = metadata_catalog.pool
        if not pool:
            return
        try:
            with pool.connection() as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        f"""
                        CREATE EXTENSION IF NOT EXISTS vector;
                        CREATE EXTENSION IF NOT EXISTS pg_trgm;

                        CREATE TABLE IF NOT EXISTS knowledge_chunks (
                            id UUID PRIMARY KEY,
                            doc_id TEXT NOT NULL,
                            doc_fqn TEXT NOT NULL,
                            filename TEXT NOT NULL,
                            media_type TEXT NOT NULL,
                            chunk_index INTEGER NOT NULL DEFAULT 1,
                            chunk_label TEXT NOT NULL,
                            title TEXT DEFAULT '',
                            content TEXT NOT NULL,
                            metadata JSONB DEFAULT '{{}}'::jsonb,
                            content_tsv tsvector GENERATED ALWAYS AS (
                                to_tsvector('simple', coalesce(title, '') || ' ' || content)
                            ) STORED,
                            embedding halfvec({settings.embedding_dim}) NOT NULL,
                            indexed_at DOUBLE PRECISION NOT NULL
                        );

                        CREATE INDEX IF NOT EXISTS idx_kc_doc_id ON knowledge_chunks (doc_id);
                        CREATE INDEX IF NOT EXISTS idx_kc_tsv ON knowledge_chunks USING gin (content_tsv);
                        CREATE INDEX IF NOT EXISTS idx_kc_trgm ON knowledge_chunks USING gin (content gin_trgm_ops);
                        CREATE INDEX IF NOT EXISTS idx_kc_hnsw ON knowledge_chunks USING hnsw (embedding halfvec_cosine_ops);
                        """
                    )
                conn.commit()
            self.refresh_corpus_gauges()
        except Exception as exc:
            logger.warning("knowledge_schema_init_warning", error=str(exc))

    def refresh_corpus_gauges(self) -> tuple[int, int]:
        pool = metadata_catalog.pool
        if not pool:
            return 0, 0
        try:
            with pool.connection() as conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT COUNT(DISTINCT doc_id), COUNT(*) FROM knowledge_chunks")
                    row = cur.fetchone()
                    docs_cnt = int(row[0] or 0) if row else 0
                    chunks_cnt = int(row[1] or 0) if row else 0
            RAG_CORPUS_DOCUMENTS.set(docs_cnt)
            RAG_CORPUS_CHUNKS.set(chunks_cnt)
            return docs_cnt, chunks_cnt
        except Exception:
            return 0, 0

    def upsert_chunks(self, records: list[dict[str, Any]]) -> None:
        pool = metadata_catalog.pool
        if not pool or not records:
            return
        with pool.connection() as conn:
            with conn.cursor() as cur:
                for rec in records:
                    cur.execute(
                        """
                        INSERT INTO knowledge_chunks (
                            id, doc_id, doc_fqn, filename, media_type, chunk_index, chunk_label,
                            title, content, metadata, embedding, indexed_at
                        )
                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s::halfvec, %s)
                        ON CONFLICT (id) DO UPDATE SET
                            title = EXCLUDED.title,
                            content = EXCLUDED.content,
                            metadata = EXCLUDED.metadata,
                            embedding = EXCLUDED.embedding,
                            indexed_at = EXCLUDED.indexed_at
                        """,
                        (
                            rec["id"],
                            rec["doc_id"],
                            rec["doc_fqn"],
                            rec["filename"],
                            rec["media_type"],
                            rec["chunk_index"],
                            rec["chunk_label"],
                            rec.get("title", ""),
                            rec["content"],
                            Jsonb(rec.get("metadata", {})),
                            json.dumps(rec["embedding"]),
                            rec["indexed_at"],
                        ),
                    )
            conn.commit()

    def ingest_file(self, filename: str, content: bytes, content_type: str) -> dict[str, Any]:
        start = time.perf_counter()
        doc_id = uuid.uuid4().hex[:12]
        ext = filename.rsplit(".", 1)[-1].lower() if "." in filename else ""
        is_pdf = ext == "pdf" or "pdf" in (content_type or "").lower()
        media_type = "pdf" if is_pdf else "text"

        try:
            if is_pdf:
                pdf = fitz.open(stream=content, filetype="pdf")
                pages_text = [page.get_text("text").strip() for page in pdf]
                pdf.close()
                text_str = "\n\n".join(p for p in pages_text if p)
            else:
                text_str = content.decode("utf-8", errors="replace")

            chunks = self._chunk_text(text_str, chunk_size=900, overlap=150)
            records: list[dict[str, Any]] = []
            created_chunks: list[dict[str, Any]] = []
            doc_fqn = f"serving.knowledge.{doc_id}"

            for idx, chunk in enumerate(chunks):
                vec = gemini_service.embed_text(f"Document: {filename}\n{chunk}")
                cid = str(uuid.uuid5(uuid.NAMESPACE_DNS, f"{doc_id}:chunk:{idx}"))
                records.append(
                    {
                        "id": cid,
                        "doc_id": doc_id,
                        "doc_fqn": doc_fqn,
                        "filename": filename,
                        "media_type": media_type,
                        "chunk_index": idx + 1,
                        "chunk_label": f"chunk_{idx + 1}",
                        "title": filename,
                        "content": chunk,
                        "metadata": {"media_type": media_type},
                        "embedding": vec,
                        "indexed_at": time.time(),
                    }
                )
                created_chunks.append({"id": cid, "chunk_label": f"chunk_{idx + 1}", "preview": chunk[:160]})

            self.upsert_chunks(records)
            metadata_catalog.register_document_lineage(
                doc_id=doc_id,
                filename=filename,
                media_type=media_type,
                chunks_count=len(records),
            )

            duration = time.perf_counter() - start
            RAG_INGESTIONS_TOTAL.labels(media_type=media_type, status="ok").inc()
            RAG_INGESTION_DURATION.labels(media_type=media_type).observe(duration)
            self.refresh_corpus_gauges()

            logger.info(
                "knowledge_ingest_complete",
                doc_id=doc_id,
                filename=filename,
                media_type=media_type,
                chunks=len(records),
                duration_ms=round(duration * 1000, 1),
            )
            return {
                "doc_id": doc_id,
                "doc_fqn": doc_fqn,
                "filename": filename,
                "media_type": media_type,
                "chunks_indexed": len(records),
                "duration_ms": round(duration * 1000, 1),
                "chunks": created_chunks,
            }
        except Exception as exc:
            RAG_INGESTIONS_TOTAL.labels(media_type=media_type, status="error").inc()
            logger.error("knowledge_ingest_failed", filename=filename, error=str(exc))
            raise

    def search(self, query: str, top_k: int = 4, rrf_k: int = 60) -> list[dict[str, Any]]:
        """Hybrid search: pgvector EM (halfvec) + FTS (tsvector) + Fuzzy (pg_trgm) fused via RRF."""
        pool = metadata_catalog.pool
        if not pool or not query.strip():
            return []

        start = time.perf_counter()
        semantic_vec = gemini_service.embed_text(query)
        vec_lit = json.dumps(semantic_vec)
        cand_limit = max(top_k * 6, 30)

        try:
            with pool.connection() as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        WITH vector_hits AS (
                            SELECT id,
                                   ROW_NUMBER() OVER (ORDER BY embedding <=> %s::halfvec ASC) AS r_vec,
                                   1.0 - (embedding <=> %s::halfvec) AS semantic_score
                            FROM knowledge_chunks
                            ORDER BY embedding <=> %s::halfvec ASC
                            LIMIT %s
                        ),
                        fts_hits AS (
                            SELECT id,
                                   ROW_NUMBER() OVER (
                                       ORDER BY ts_rank_cd(content_tsv, websearch_to_tsquery('simple', %s)) DESC
                                   ) AS r_fts
                            FROM knowledge_chunks
                            WHERE content_tsv @@ websearch_to_tsquery('simple', %s)
                            LIMIT %s
                        ),
                        trgm_hits AS (
                            SELECT id,
                                   ROW_NUMBER() OVER (ORDER BY word_similarity(%s, content) DESC) AS r_trgm,
                                   word_similarity(%s, content) AS lexical_score
                            FROM knowledge_chunks
                            WHERE word_similarity(%s, content) > 0.15
                            LIMIT %s
                        ),
                        fused AS (
                            SELECT COALESCE(v.id, f.id, t.id) AS id,
                                   COALESCE(v.semantic_score, 0.0) AS semantic_score,
                                   COALESCE(t.lexical_score, 0.0) AS lexical_score,
                                   (
                                       COALESCE(1.0 / (%s + v.r_vec), 0.0) +
                                       COALESCE(0.7 / (%s + f.r_fts), 0.0) +
                                       COALESCE(0.5 / (%s + t.r_trgm), 0.0)
                                   ) AS rrf_score
                            FROM vector_hits v
                            FULL OUTER JOIN fts_hits f ON v.id = f.id
                            FULL OUTER JOIN trgm_hits t ON COALESCE(v.id, f.id) = t.id
                        )
                        SELECT k.id, k.doc_id, k.doc_fqn, k.filename, k.media_type,
                               k.chunk_index, k.chunk_label, k.title, k.content,
                               f.rrf_score, f.semantic_score, f.lexical_score
                        FROM fused f
                        JOIN knowledge_chunks k ON k.id = f.id
                        ORDER BY f.rrf_score DESC
                        LIMIT %s
                        """,
                        (
                            vec_lit, vec_lit, vec_lit, cand_limit,
                            query, query, cand_limit,
                            query, query, query, cand_limit,
                            rrf_k, rrf_k, rrf_k,
                            top_k,
                        ),
                    )
                    rows = cur.fetchall()
        except Exception as exc:
            logger.warning("hybrid_rrf_search_failed", error=str(exc))
            return []

        results: list[dict[str, Any]] = []
        for r in rows:
            results.append(
                {
                    "id": str(r[0]),
                    "doc_id": r[1],
                    "doc_fqn": r[2],
                    "filename": r[3],
                    "media_type": r[4],
                    "chunk_index": r[5],
                    "chunk_label": r[6],
                    "title": r[7] or r[3],
                    "content": r[8] or "",
                    "score": round(float(r[9] or 0.0), 5),
                    "semantic_score": round(float(r[10] or 0.0), 4),
                    "lexical_score": round(float(r[11] or 0.0), 4),
                }
            )

        duration = time.perf_counter() - start
        RAG_RETRIEVAL_DURATION.labels(mode="hybrid_rrf").observe(duration)
        if results:
            RAG_SIMILARITY_SCORE.observe(max(0.0, min(1.0, results[0]["score"])))

        return results

    def list_documents(self) -> list[dict[str, Any]]:
        pool = metadata_catalog.pool
        if not pool:
            return []
        try:
            with pool.connection() as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        SELECT id, doc_id, doc_fqn, filename, media_type, chunk_index, chunk_label,
                               content, indexed_at
                        FROM knowledge_chunks
                        ORDER BY indexed_at DESC, chunk_index ASC
                        LIMIT 2000
                        """
                    )
                    rows = cur.fetchall()

            docs: dict[str, dict[str, Any]] = {}
            for r in rows:
                cid, doc_id, doc_fqn, filename, media_type, chunk_index, chunk_label, content, indexed_at = r
                if doc_id not in docs:
                    docs[doc_id] = {
                        "doc_id": doc_id,
                        "doc_fqn": doc_fqn,
                        "filename": filename,
                        "media_type": media_type,
                        "chunks_count": 0,
                        "preview": (content or "")[:280],
                        "indexed_at": indexed_at or 0,
                        "chunks": [],
                    }
                docs[doc_id]["chunks_count"] += 1
                docs[doc_id]["chunks"].append(
                    {
                        "id": str(cid),
                        "chunk_index": chunk_index or 1,
                        "chunk_label": chunk_label,
                        "preview": (content or "")[:180],
                    }
                )

            result = list(docs.values())
            result.sort(key=lambda x: x.get("indexed_at", 0), reverse=True)
            return result
        except Exception as exc:
            logger.warning("knowledge_list_docs_failed", error=str(exc))
            return []

    def delete_document(self, doc_id: str) -> None:
        pool = metadata_catalog.pool
        if not pool:
            return
        try:
            with pool.connection() as conn:
                with conn.cursor() as cur:
                    cur.execute("DELETE FROM knowledge_chunks WHERE doc_id = %s", (doc_id,))
                conn.commit()
            metadata_catalog.delete_document_entity(doc_id)
            self.refresh_corpus_gauges()
        except Exception as exc:
            logger.error("delete_document_failed", doc_id=doc_id, error=str(exc))
            raise

    @staticmethod
    def _chunk_text(text: str, chunk_size: int = 900, overlap: int = 150) -> list[str]:
        clean = text.strip()
        if not clean:
            return []
        chunks = []
        start = 0
        while start < len(clean):
            end = start + chunk_size
            chunks.append(clean[start:end])
            if end >= len(clean):
                break
            start = max(start + 1, end - overlap)
        return chunks


knowledge_store = HybridKnowledgeStore()

