import io
import json
import time
import uuid
from typing import Any, Optional

import fitz  # PyMuPDF
import numpy as np
from PIL import Image
from psycopg.types.json import Jsonb

from .config import settings
from .gemini_client import gemini_service
from .logging_setup import logger
from .metadata_catalog import metadata_catalog
from .metrics import (
    RAG_CORPUS_DOCUMENTS,
    RAG_CORPUS_PATCHES,
    RAG_INGESTION_DURATION,
    RAG_INGESTIONS_TOTAL,
    RAG_RETRIEVAL_DURATION,
    RAG_SIMILARITY_SCORE,
)
from .storage import object_storage

PATCH_GRID = [
    ("global", (0.0, 0.0, 1.0, 1.0), "full"),
    ("top_left", (0.0, 0.0, 0.5, 0.5), "top_left"),
    ("top_right", (0.5, 0.0, 1.0, 0.5), "top_right"),
    ("bottom_left", (0.0, 0.5, 0.5, 1.0), "bottom_left"),
    ("bottom_right", (0.5, 0.5, 1.0, 1.0), "bottom_right"),
]


class PixelRAGEngine:
    """Multimodal Pixel RAG engine backed by PostgreSQL pgvector (dual semantic + visual vectors) & hybrid asset storage."""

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

                        CREATE TABLE IF NOT EXISTS pixel_rag_patches (
                            id UUID PRIMARY KEY,
                            doc_id TEXT NOT NULL,
                            doc_fqn TEXT NOT NULL,
                            filename TEXT NOT NULL,
                            media_type TEXT NOT NULL,
                            page_num INTEGER NOT NULL DEFAULT 1,
                            patch_label TEXT NOT NULL,
                            bbox JSONB NOT NULL DEFAULT '[0,0,1,1]'::jsonb,
                            raw_key TEXT DEFAULT '',
                            full_image_key TEXT DEFAULT '',
                            patch_image_key TEXT DEFAULT '',
                            caption TEXT DEFAULT '',
                            region_note TEXT DEFAULT '',
                            ocr_text TEXT DEFAULT '',
                            visual_elements JSONB DEFAULT '[]'::jsonb,
                            dominant_colors JSONB DEFAULT '[]'::jsonb,
                            semantic_vec vector({settings.embedding_dim}) NOT NULL,
                            visual_vec vector(24) NOT NULL,
                            indexed_at DOUBLE PRECISION NOT NULL
                        );

                        CREATE INDEX IF NOT EXISTS idx_pixel_rag_doc_id ON pixel_rag_patches (doc_id);
                        """
                    )
                conn.commit()
            self.refresh_corpus_gauges()
        except Exception as exc:
            logger.warning("pgvector_schema_init_warning", error=str(exc))

    def refresh_corpus_gauges(self) -> tuple[int, int]:
        pool = metadata_catalog.pool
        if not pool:
            return 0, 0
        try:
            with pool.connection() as conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT COUNT(DISTINCT doc_id), COUNT(*) FROM pixel_rag_patches")
                    row = cur.fetchone()
                    docs_cnt = int(row[0] or 0) if row else 0
                    patches_cnt = int(row[1] or 0) if row else 0
            RAG_CORPUS_DOCUMENTS.set(docs_cnt)
            RAG_CORPUS_PATCHES.set(patches_cnt)
            return docs_cnt, patches_cnt
        except Exception:
            return 0, 0

    def upsert_patches(self, records: list[dict[str, Any]]) -> None:
        pool = metadata_catalog.pool
        if not pool or not records:
            return
        with pool.connection() as conn:
            with conn.cursor() as cur:
                for rec in records:
                    cur.execute(
                        """
                        INSERT INTO pixel_rag_patches (
                            id, doc_id, doc_fqn, filename, media_type, page_num, patch_label,
                            bbox, raw_key, full_image_key, patch_image_key, caption, region_note,
                            ocr_text, visual_elements, dominant_colors, semantic_vec, visual_vec, indexed_at
                        )
                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s::vector, %s::vector, %s)
                        ON CONFLICT (id) DO UPDATE SET
                            caption = EXCLUDED.caption,
                            region_note = EXCLUDED.region_note,
                            ocr_text = EXCLUDED.ocr_text,
                            semantic_vec = EXCLUDED.semantic_vec,
                            visual_vec = EXCLUDED.visual_vec,
                            indexed_at = EXCLUDED.indexed_at
                        """,
                        (
                            rec["id"],
                            rec["doc_id"],
                            rec["doc_fqn"],
                            rec["filename"],
                            rec["media_type"],
                            rec["page_num"],
                            rec["patch_label"],
                            Jsonb(rec["bbox"]),
                            rec["raw_key"],
                            rec["full_image_key"],
                            rec["patch_image_key"],
                            rec["caption"],
                            rec["region_note"],
                            rec["ocr_text"],
                            Jsonb(rec.get("visual_elements", [])),
                            Jsonb(rec.get("dominant_colors", [])),
                            json.dumps(rec["semantic_vec"]),
                            json.dumps(rec["visual_vec"]),
                            rec["indexed_at"],
                        ),
                    )
            conn.commit()

    def ingest_file(self, filename: str, content: bytes, content_type: str) -> dict[str, Any]:
        start = time.perf_counter()
        doc_id = uuid.uuid4().hex[:12]
        ext = filename.rsplit(".", 1)[-1].lower() if "." in filename else ""
        is_pdf = ext == "pdf" or "pdf" in (content_type or "").lower()
        is_image = ext in {"png", "jpg", "jpeg", "webp", "bmp", "gif"} or (content_type or "").startswith("image/")

        media_type = "pdf" if is_pdf else ("image" if is_image else "text")
        raw_object_key = f"{doc_id}/{filename}"
        asset_uri = object_storage.put_bytes(
            settings.serving_s3_raw_bucket,
            raw_object_key,
            content,
            content_type or "application/octet-stream",
        )

        records: list[dict[str, Any]] = []
        created_patches: list[dict[str, Any]] = []

        try:
            if is_image:
                records, created_patches = self._index_image_bytes(
                    doc_id=doc_id,
                    filename=filename,
                    page_num=1,
                    image_bytes=content,
                    raw_object_key=raw_object_key,
                    media_type="image",
                )
            elif is_pdf:
                pdf = fitz.open(stream=content, filetype="pdf")
                max_pages = min(len(pdf), 8)
                for page_idx in range(max_pages):
                    page = pdf[page_idx]
                    pix = page.get_pixmap(dpi=150)
                    page_png = pix.tobytes("png")
                    page_text = page.get_text("text").strip()
                    p_recs, p_patches = self._index_image_bytes(
                        doc_id=doc_id,
                        filename=filename,
                        page_num=page_idx + 1,
                        image_bytes=page_png,
                        raw_object_key=raw_object_key,
                        media_type="pdf",
                        extra_text=page_text,
                    )
                    records.extend(p_recs)
                    created_patches.extend(p_patches)
                pdf.close()
            else:
                text_str = content.decode("utf-8", errors="replace")
                records, created_patches = self._index_text_document(
                    doc_id=doc_id,
                    filename=filename,
                    text_str=text_str,
                    raw_object_key=raw_object_key,
                )

            self.upsert_patches(records)

            doc_fqn = metadata_catalog.register_document_lineage(
                doc_id=doc_id,
                filename=filename,
                media_type=media_type,
                patches_count=len(records),
                asset_uri=asset_uri,
            )

            duration = time.perf_counter() - start
            RAG_INGESTIONS_TOTAL.labels(media_type=media_type, status="ok").inc()
            RAG_INGESTION_DURATION.labels(media_type=media_type).observe(duration)
            self.refresh_corpus_gauges()

            logger.info(
                "pixel_rag_ingest_complete",
                doc_id=doc_id,
                filename=filename,
                media_type=media_type,
                patches=len(records),
                duration_ms=round(duration * 1000, 1),
            )
            return {
                "doc_id": doc_id,
                "doc_fqn": doc_fqn,
                "filename": filename,
                "media_type": media_type,
                "asset_uri": asset_uri,
                "patches_indexed": len(records),
                "duration_ms": round(duration * 1000, 1),
                "patches": created_patches,
            }
        except Exception as exc:
            RAG_INGESTIONS_TOTAL.labels(media_type=media_type, status="error").inc()
            logger.error("pixel_rag_ingest_failed", filename=filename, error=str(exc))
            raise

    def _index_image_bytes(
        self,
        doc_id: str,
        filename: str,
        page_num: int,
        image_bytes: bytes,
        raw_object_key: str,
        media_type: str,
        extra_text: str = "",
    ) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        img = Image.open(io.BytesIO(image_bytes)).convert("RGB")
        width, height = img.size

        full_buf = io.BytesIO()
        img.save(full_buf, format="PNG")
        full_png = full_buf.getvalue()
        full_patch_key = f"{doc_id}/p{page_num}_full.png"
        object_storage.put_bytes(settings.serving_s3_patch_bucket, full_patch_key, full_png, "image/png")

        vision = gemini_service.analyze_image_for_rag(full_png, "image/png", f"{filename} (page {page_num})")
        dominant_colors = self._extract_dominant_palette(img)
        quadrant_notes = vision.get("quadrants") or {}

        records: list[dict[str, Any]] = []
        patches_meta: list[dict[str, Any]] = []

        for patch_label, (x1, y1, x2, y2), q_key in PATCH_GRID:
            crop_box = (int(x1 * width), int(y1 * height), max(1, int(x2 * width)), max(1, int(y2 * height)))
            cropped = img.crop(crop_box)
            crop_buf = io.BytesIO()
            cropped.save(crop_buf, format="PNG")
            crop_bytes = crop_buf.getvalue()

            patch_key = full_patch_key if patch_label == "global" else f"{doc_id}/p{page_num}_{patch_label}.png"
            if patch_label != "global":
                object_storage.put_bytes(settings.serving_s3_patch_bucket, patch_key, crop_bytes, "image/png")

            visual_vec = self._compute_visual_feature_vector(cropped)
            q_note = quadrant_notes.get(q_key, "") if q_key != "full" else ""
            composite_text = "\n".join(
                part
                for part in [
                    f"File: {filename} | Page: {page_num} | Region: {patch_label}",
                    f"Caption: {vision.get('caption', '')}",
                    f"Region detail: {q_note}" if q_note else "",
                    f"OCR Text: {vision.get('ocr_text', '')}",
                    f"PDF Text: {extra_text[:2000]}" if extra_text else "",
                    f"Elements: {', '.join(map(str, vision.get('visual_elements', [])))}",
                ]
                if part
            )
            semantic_vec = gemini_service.embed_text(composite_text)

            point_id = str(uuid.uuid5(uuid.NAMESPACE_DNS, f"{doc_id}:p{page_num}:{patch_label}"))
            rec = {
                "id": point_id,
                "doc_id": doc_id,
                "doc_fqn": f"serving.pixel_rag.{doc_id}",
                "filename": filename,
                "media_type": media_type,
                "page_num": page_num,
                "patch_label": patch_label,
                "bbox": [x1, y1, x2, y2],
                "raw_key": raw_object_key,
                "full_image_key": full_patch_key,
                "patch_image_key": patch_key,
                "caption": vision.get("caption", ""),
                "region_note": q_note or vision.get("caption", ""),
                "ocr_text": vision.get("ocr_text", "") or extra_text[:1500],
                "visual_elements": vision.get("visual_elements", []),
                "dominant_colors": dominant_colors,
                "semantic_vec": semantic_vec,
                "visual_vec": visual_vec,
                "indexed_at": time.time(),
            }
            records.append(rec)
            patches_meta.append(
                {
                    "id": point_id,
                    "patch_label": patch_label,
                    "bbox": [x1, y1, x2, y2],
                    "patch_url": f"/api/rag/assets/{settings.serving_s3_patch_bucket}/{patch_key}",
                    "full_image_url": f"/api/rag/assets/{settings.serving_s3_patch_bucket}/{full_patch_key}",
                    "caption": rec["caption"],
                }
            )

        return records, patches_meta

    def _index_text_document(
        self,
        doc_id: str,
        filename: str,
        text_str: str,
        raw_object_key: str,
    ) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        chunks = self._chunk_text(text_str, chunk_size=900, overlap=150)
        records: list[dict[str, Any]] = []
        patches_meta: list[dict[str, Any]] = []
        zero_visual = [0.0] * 24
        zero_visual[0] = 1.0

        for idx, chunk in enumerate(chunks):
            semantic_vec = gemini_service.embed_text(f"File: {filename}\n{chunk}")
            point_id = str(uuid.uuid5(uuid.NAMESPACE_DNS, f"{doc_id}:chunk:{idx}"))
            records.append(
                {
                    "id": point_id,
                    "doc_id": doc_id,
                    "doc_fqn": f"serving.pixel_rag.{doc_id}",
                    "filename": filename,
                    "media_type": "text",
                    "page_num": idx + 1,
                    "patch_label": f"chunk_{idx + 1}",
                    "bbox": [0.0, 0.0, 1.0, 1.0],
                    "raw_key": raw_object_key,
                    "full_image_key": "",
                    "patch_image_key": "",
                    "caption": chunk[:240],
                    "region_note": chunk,
                    "ocr_text": chunk,
                    "visual_elements": [],
                    "dominant_colors": [],
                    "semantic_vec": semantic_vec,
                    "visual_vec": zero_visual,
                    "indexed_at": time.time(),
                }
            )
            patches_meta.append({"id": point_id, "patch_label": f"chunk_{idx + 1}", "caption": chunk[:160]})

        return records, patches_meta

    def search(
        self,
        query: str,
        top_k: int = 4,
        query_image_bytes: Optional[bytes] = None,
        query_image_mime: str = "image/png",
    ) -> list[dict[str, Any]]:
        pool = metadata_catalog.pool
        if not pool:
            return []

        start = time.perf_counter()
        mode = "multimodal" if query_image_bytes else "text"

        search_text = query
        visual_vec: Optional[list[float]] = None

        if query_image_bytes:
            try:
                q_img = Image.open(io.BytesIO(query_image_bytes)).convert("RGB")
                visual_vec = self._compute_visual_feature_vector(q_img)
                q_vision = gemini_service.analyze_image_for_rag(query_image_bytes, query_image_mime, "query_image")
                search_text = f"{query}\n{q_vision.get('caption', '')}\n{q_vision.get('ocr_text', '')}".strip()
            except Exception as exc:
                logger.warning("query_image_parse_failed", error=str(exc))

        semantic_vec = gemini_service.embed_text(search_text or "visual document")
        sem_lit = json.dumps(semantic_vec)
        limit = max(top_k, 4)

        try:
            with pool.connection() as conn:
                with conn.cursor() as cur:
                    if visual_vec is not None:
                        vis_lit = json.dumps(visual_vec)
                        cur.execute(
                            """
                            SELECT id, doc_id, doc_fqn, filename, media_type, page_num, patch_label,
                                   bbox, full_image_key, patch_image_key, caption, region_note,
                                   ocr_text, dominant_colors,
                                   1.0 - (semantic_vec <=> %s::vector) AS semantic_score,
                                   1.0 - (visual_vec <=> %s::vector) AS visual_score
                            FROM pixel_rag_patches
                            ORDER BY (0.72 * (1.0 - (semantic_vec <=> %s::vector)) + 0.28 * (1.0 - (visual_vec <=> %s::vector))) DESC
                            LIMIT %s
                            """,
                            (sem_lit, vis_lit, sem_lit, vis_lit, limit),
                        )
                    else:
                        cur.execute(
                            """
                            SELECT id, doc_id, doc_fqn, filename, media_type, page_num, patch_label,
                                   bbox, full_image_key, patch_image_key, caption, region_note,
                                   ocr_text, dominant_colors,
                                   1.0 - (semantic_vec <=> %s::vector) AS semantic_score,
                                   0.0 AS visual_score
                            FROM pixel_rag_patches
                            ORDER BY semantic_vec <=> %s::vector ASC
                            LIMIT %s
                            """,
                            (sem_lit, sem_lit, limit),
                        )
                    rows = cur.fetchall()
        except Exception as exc:
            logger.warning("pgvector_search_failed", error=str(exc))
            return []

        results: list[dict[str, Any]] = []
        for r in rows:
            sem_s = float(r[14] or 0.0)
            vis_s = float(r[15] or 0.0)
            combined = (0.72 * sem_s + 0.28 * vis_s) if visual_vec is not None else sem_s
            full_key = r[8] or ""
            patch_key = r[9] or ""
            results.append(
                {
                    "id": str(r[0]),
                    "doc_id": r[1],
                    "doc_fqn": r[2],
                    "filename": r[3],
                    "media_type": r[4],
                    "page_num": r[5],
                    "patch_label": r[6],
                    "bbox": r[7] or [0, 0, 1, 1],
                    "score": round(combined, 4),
                    "semantic_score": round(sem_s, 4),
                    "visual_score": round(vis_s, 4),
                    "caption": r[10] or "",
                    "region_note": r[11] or "",
                    "ocr_text": r[12] or "",
                    "dominant_colors": r[13] or [],
                    "full_image_key": full_key,
                    "patch_image_key": patch_key,
                    "full_image_url": f"/api/rag/assets/{settings.serving_s3_patch_bucket}/{full_key}" if full_key else None,
                    "patch_url": f"/api/rag/assets/{settings.serving_s3_patch_bucket}/{patch_key}" if patch_key else None,
                }
            )

        duration = time.perf_counter() - start
        RAG_RETRIEVAL_DURATION.labels(mode=mode).observe(duration)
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
                        SELECT id, doc_id, doc_fqn, filename, media_type, page_num, patch_label,
                               bbox, full_image_key, patch_image_key, caption, ocr_text, dominant_colors, indexed_at
                        FROM pixel_rag_patches
                        ORDER BY indexed_at DESC, page_num ASC
                        LIMIT 2000
                        """
                    )
                    rows = cur.fetchall()

            docs: dict[str, dict[str, Any]] = {}
            for r in rows:
                pid, doc_id, doc_fqn, filename, media_type, page_num, patch_label, bbox, full_key, patch_key, caption, ocr_text, dom_colors, indexed_at = r
                if doc_id not in docs:
                    docs[doc_id] = {
                        "doc_id": doc_id,
                        "doc_fqn": doc_fqn,
                        "filename": filename,
                        "media_type": media_type,
                        "pages": set(),
                        "patches_count": 0,
                        "caption": caption or "",
                        "ocr_preview": (ocr_text or "")[:240],
                        "dominant_colors": dom_colors or [],
                        "preview_url": f"/api/rag/assets/{settings.serving_s3_patch_bucket}/{full_key}" if full_key else None,
                        "indexed_at": indexed_at or 0,
                        "patches": [],
                    }
                docs[doc_id]["patches_count"] += 1
                docs[doc_id]["pages"].add(page_num or 1)
                docs[doc_id]["patches"].append(
                    {
                        "id": str(pid),
                        "page_num": page_num or 1,
                        "patch_label": patch_label,
                        "bbox": bbox,
                        "patch_url": f"/api/rag/assets/{settings.serving_s3_patch_bucket}/{patch_key}" if patch_key else None,
                    }
                )

            result = []
            for d in docs.values():
                d["pages_count"] = len(d.pop("pages"))
                result.append(d)
            result.sort(key=lambda x: x.get("indexed_at", 0), reverse=True)
            return result
        except Exception as exc:
            logger.warning("pgvector_list_docs_failed", error=str(exc))
            return []

    def delete_document(self, doc_id: str) -> None:
        pool = metadata_catalog.pool
        if not pool:
            return
        try:
            with pool.connection() as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        "SELECT raw_key, patch_image_key, full_image_key FROM pixel_rag_patches WHERE doc_id = %s",
                        (doc_id,),
                    )
                    for raw_key, patch_key, full_key in cur.fetchall():
                        if raw_key:
                            object_storage.delete_object(settings.serving_s3_raw_bucket, raw_key)
                        if patch_key:
                            object_storage.delete_object(settings.serving_s3_patch_bucket, patch_key)
                        if full_key:
                            object_storage.delete_object(settings.serving_s3_patch_bucket, full_key)

                    cur.execute("DELETE FROM pixel_rag_patches WHERE doc_id = %s", (doc_id,))
                conn.commit()
            metadata_catalog.delete_document_entity(doc_id)
            self.refresh_corpus_gauges()
        except Exception as exc:
            logger.error("delete_document_failed", doc_id=doc_id, error=str(exc))
            raise

    @staticmethod
    def _compute_visual_feature_vector(img: Image.Image) -> list[float]:
        small = img.resize((64, 64))
        arr = np.asarray(small, dtype=np.float32) / 255.0
        r_hist, _ = np.histogram(arr[:, :, 0], bins=6, range=(0.0, 1.0))
        g_hist, _ = np.histogram(arr[:, :, 1], bins=6, range=(0.0, 1.0))
        b_hist, _ = np.histogram(arr[:, :, 2], bins=6, range=(0.0, 1.0))
        lum = 0.299 * arr[:, :, 0] + 0.587 * arr[:, :, 1] + 0.114 * arr[:, :, 2]
        l_hist, _ = np.histogram(lum, bins=4, range=(0.0, 1.0))
        gx = np.abs(np.diff(lum, axis=1)).mean()
        gy = np.abs(np.diff(lum, axis=0)).mean()
        vec = np.concatenate(
            [
                r_hist.astype(np.float32),
                g_hist.astype(np.float32),
                b_hist.astype(np.float32),
                l_hist.astype(np.float32),
                np.array([gx * 10.0, gy * 10.0], dtype=np.float32),
            ]
        )
        norm = float(np.linalg.norm(vec)) or 1.0
        return (vec / norm).tolist()

    @staticmethod
    def _extract_dominant_palette(img: Image.Image, k: int = 4) -> list[str]:
        quant = img.resize((48, 48)).quantize(colors=k).convert("RGB")
        colors = quant.getcolors(maxcolors=48 * 48) or []
        colors.sort(key=lambda c: c[0], reverse=True)
        return [f"#{r:02x}{g:02x}{b:02x}" for _, (r, g, b) in colors[:k]]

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


pixel_rag = PixelRAGEngine()

